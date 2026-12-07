package uploader

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// fileDitchUploadBase is a var so unit tests can point it at an httptest
// server without touching the live service.
//
// FileDitch's own server (observed live) rejects its browser chunked.php
// protocol for scripts ("chunked.php is the browser uploader, not an API.
// Scripts must use /upload.php"), so this uploader uses the documented
// script API only: a single raw PUT/POST to /upload.php?filename=... whose
// JSON response carries the final link.
var fileDitchUploadBase = "https://new.fileditch.com/upload.php"

// fileDitchMaxSize is FileDitch's per-file cap (150 GB per their FAQ and
// API docs; the shipped browser JS uses a 155 GiB constant). It is a var so
// the oversize-rejection test can shrink it instead of writing gigabytes.
var fileDitchMaxSize = int64(150) * 1024 * 1024 * 1024

const (
	// fileDitchMaxAttempts bounds whole-upload retries. A raw PUT restarts
	// from byte zero, so unlike a multipart host there is nothing to resume;
	// two attempts keeps a dead host from eating hours.
	fileDitchMaxAttempts = 2

	// fileDitchBodyTimeout bounds the single PUT that streams the whole file.
	// Multi-GB uploads over slow links can take a long time; VikingFile uses
	// the same ceiling.
	fileDitchBodyTimeout = 120 * time.Minute

	// fileDitchRetryableStatus groups status codes worth a second attempt.
	fileDitchRetryWaitCap = 30 * time.Second
)

// FileDitchUploader uploads files anonymously to new.fileditch.com.
// No account, no API key, files kept indefinitely while they receive
// occasional accesses (45-day untouched files are reclaim candidates).
type FileDitchUploader struct {
	client *http.Client
}

// NewFileDitchUploader creates a new anonymous FileDitch uploader instance.
func NewFileDitchUploader() *FileDitchUploader {
	return &FileDitchUploader{
		client: &http.Client{
			Timeout: fileDitchBodyTimeout,
			Transport: &http.Transport{
				MaxIdleConns:          100,
				MaxIdleConnsPerHost:   100,
				IdleConnTimeout:       90 * time.Second,
				DisableCompression:    true,
				TLSHandshakeTimeout:   30 * time.Second,
				ResponseHeaderTimeout: 90 * time.Second,
				DialContext:           (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

type fileDitchUploadResponse struct {
	Success  bool   `json:"success"`
	URL      string `json:"url"`
	Filename string `json:"filename"`
	Size     int64  `json:"size"`
	Error    string `json:"error"`
}

// Upload uploads a file anonymously to FileDitch and returns its direct link.
func (u *FileDitchUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file anonymously to FileDitch via a single
// streamed PUT and reports progress through fn.
func (u *FileDitchUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	release, ok := acquireHostSem("FileDitch")
	if !ok {
		return "", fmt.Errorf("fileditch: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("fileditch: stat file: %w", err)
	}
	if fi.Size() <= 0 {
		return "", fmt.Errorf("fileditch: empty file cannot be uploaded")
	}
	if fi.Size() > fileDitchMaxSize {
		return "", fmt.Errorf("fileditch: file is %d bytes, over the %d byte per-file cap", fi.Size(), fileDitchMaxSize)
	}

	var lastErr error
	for attempt := 1; attempt <= fileDitchMaxAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}

		link, err := u.putFile(filePath, fi, progress)
		if err == nil {
			if progress != nil {
				progress("FileDitch", fi.Size(), fi.Size())
			}
			return link, nil
		}
		lastErr = err
		if isFileDitchFatal(err) {
			return "", err
		}
		if isUploadRateLimited(err) {
			time.Sleep(uploadBackoff(attempt, err))
		}
	}

	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("all FileDitch upload attempts failed")
}

// putFile streams the whole file as one PUT and parses the JSON response.
func (u *FileDitchUploader) putFile(filePath string, fi os.FileInfo, progress ProgressFunc) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("fileditch: open file: %w", err)
	}
	defer file.Close()

	form := url.Values{}
	form.Set("filename", filepath.Base(filePath))
	endpoint := fileDitchUploadBase + "?" + form.Encode()

	ctx, cancel := context.WithTimeout(context.Background(), fileDitchBodyTimeout)
	defer cancel()

	// Clamp cur to total-1 inside chunkProgressReader, then report 100% only
	// after the response is parsed — same convention VikingFile uses so a
	// fully-sent body that fails to parse still gets retried.
	sentBytes := new(int64)
	pr := &chunkProgressReader{
		host:      "FileDitch",
		r:         file,
		sentTotal: sentBytes,
		total:     fi.Size(),
		progress:  progress,
	}

	req, err := http.NewRequestWithContext(ctx, "PUT", endpoint, pr)
	if err != nil {
		return "", fmt.Errorf("fileditch: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", defaultUserAgent)
	req.ContentLength = fi.Size()

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("fileditch: upload request: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", fileDitchStatusError(resp.StatusCode, bodyBytes)
	}

	var out fileDitchUploadResponse
	if err := json.Unmarshal(bodyBytes, &out); err != nil {
		return "", fmt.Errorf("fileditch: decode upload response: %w (%s)", err, snippet(bodyBytes))
	}
	if out.Error != "" {
		return "", fmt.Errorf("fileditch: upload rejected: %s", out.Error)
	}
	link := strings.TrimSpace(out.URL)
	if link == "" {
		return "", fmt.Errorf("fileditch: upload returned no URL: %s", snippet(bodyBytes))
	}
	return link, nil
}

// fileDitchStatusError turns a non-2xx status into a classified error.
func fileDitchStatusError(statusCode int, body []byte) error {
	detail := snippet(body)
	var parsed fileDitchUploadResponse
	if json.Unmarshal(body, &parsed) == nil && strings.TrimSpace(parsed.Error) != "" {
		detail = strings.TrimSpace(parsed.Error)
	}
	err := fmt.Errorf("fileditch: upload failed with status %d: %s", statusCode, detail)
	if statusCode == http.StatusForbidden {
		// FileDitch answers 403 with its own JSON when uploads are closed
		// ("Uploads closed until further notice"). Make that unmistakable in
		// logs and treat it as fatal for this attempt — it will not resolve
		// by retrying within the same run.
		low := strings.ToLower(detail)
		if strings.Contains(low, "closed") || detail == "" {
			return fmt.Errorf("fileditch: uploads closed (HTTP 403): %s", detail)
		}
	}
	return err
}

// isFileDitchFatal reports whether the error is a closed/blocked upload gate
// that a same-run retry cannot fix. Rate limits and 5xx stay retryable.
func isFileDitchFatal(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "uploads closed (http 403")
}
