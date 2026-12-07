package uploader

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

// streamainBaseURL and friends are vars so unit tests can point them at an
// httptest server without touching the live service.
//
// Streamain publishes no API docs. Its web uploader is a Dropzone.js form
// (verified from the shipped application.js): POST https://streamain.com/upload
// with the file split into sequential 10 MiB multipart chunks, each carrying
// Dropzone's dzchunk* bookkeeping fields plus size/type/upload_auto_delete,
// authenticated by the csrf-token meta tag from any page and its session
// cookie. The final chunk's JSON response carries file_link.
var (
	streamainBaseURL   = "https://streamain.com"
	streamainPagePath  = "/en"
	streamainUploadURL = "https://streamain.com/upload"
)

// streamainChunkSize mirrors the shipped client exactly (chunkSize: "10485760").
// It is a var so tests can shrink it instead of uploading megabytes.
var streamainChunkSize = 10 * 1024 * 1024

const (
	// streamainChunkRetries bounds per-chunk retries (Dropzone uses retryChunks).
	streamainChunkRetries = 3

	// streamainMaxAttempts bounds whole-upload retries. Chunks cannot resume,
	// so a second attempt restarts from byte zero.
	streamainMaxAttempts = 2

	streamainPageTimeout  = 30 * time.Second
	streamainChunkTimeout = 10 * time.Minute
)

// StreamainUploader uploads videos anonymously to streamain.com.
// No account is required; with upload_auto_delete=0 files are kept with no
// automatic expiry. Only video/mp4 and video/webm are accepted.
type StreamainUploader struct {
	client *http.Client
}

// NewStreamainUploader creates a new anonymous Streamain uploader instance.
func NewStreamainUploader() *StreamainUploader {
	jar, _ := cookiejar.New(nil)
	return &StreamainUploader{
		client: &http.Client{
			Timeout: streamainChunkTimeout,
			Jar:     jar,
			Transport: &http.Transport{
				MaxIdleConns:          100,
				MaxIdleConnsPerHost:   100,
				IdleConnTimeout:       90 * time.Second,
				DisableCompression:    true,
				TLSHandshakeTimeout:   30 * time.Second,
				ResponseHeaderTimeout: 90 * time.Second,
				DialContext:           (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
				TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
			},
		},
	}
}

// streamainCSRFRe extracts the csrf-token meta tag content from any page.
var streamainCSRFRe = regexp.MustCompile(`name="csrf-token"\s+content="([^"]+)"`)

// streamainMIME maps a file extension to the two MIME types Streamain's
// uploader accepts. Empty string means the type will be rejected server-side.
func streamainMIME(ext string) string {
	switch strings.ToLower(ext) {
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".webm":
		return "video/webm"
	}
	return ""
}

type streamainUploadResponse struct {
	Type     string `json:"type"`
	FileID   string `json:"file_id"`
	FileLink string `json:"file_link"`
	Msg      string `json:"msg"`
}

// Upload uploads a video anonymously to Streamain and returns its watch link.
func (u *StreamainUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a video anonymously to Streamain via sequential
// 10 MiB chunks and reports progress through fn.
func (u *StreamainUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	release, ok := acquireHostSem("Streamain")
	if !ok {
		return "", fmt.Errorf("streamain: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("streamain: stat file: %w", err)
	}
	if fi.Size() <= 0 {
		return "", fmt.Errorf("streamain: empty file cannot be uploaded")
	}
	mime := streamainMIME(filepath.Ext(filePath))
	if mime == "" {
		return "", fmt.Errorf("streamain: only video/mp4 and video/webm files are accepted, got %q", filepath.Ext(filePath))
	}

	var lastErr error
	for attempt := 1; attempt <= streamainMaxAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}

		csrf, err := u.fetchCSRF()
		if err != nil {
			lastErr = fmt.Errorf("fetch csrf: %w", err)
			continue
		}

		link, err := u.uploadChunks(filePath, fi.Size(), mime, csrf, progress)
		if err == nil {
			if progress != nil {
				progress("Streamain", fi.Size(), fi.Size())
			}
			return link, nil
		}
		lastErr = fmt.Errorf("upload chunks: %w", err)
		if isUploadRateLimited(err) {
			time.Sleep(uploadBackoff(attempt, err))
		}
	}

	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("all Streamain upload attempts failed")
}

// fetchCSRF loads the landing page to establish the session cookie and
// returns the csrf-token meta content.
func (u *StreamainUploader) fetchCSRF() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), streamainPageTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", streamainBaseURL+streamainPagePath, nil)
	if err != nil {
		return "", fmt.Errorf("create page request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Accept", "text/html")

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("page request: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("page load failed with status %d: %s", resp.StatusCode, snippet(bodyBytes))
	}
	m := streamainCSRFRe.FindSubmatch(bodyBytes)
	if m == nil {
		return "", fmt.Errorf("csrf-token meta tag not found on page (%d bytes)", len(bodyBytes))
	}
	return string(m[1]), nil
}

// uploadChunks streams the file in sequential 10 MiB chunks exactly like the
// shipped Dropzone client (no parallel chunk uploads are configured there).
func (u *StreamainUploader) uploadChunks(filePath string, total int64, mime, csrf string, progress ProgressFunc) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("open file: %w", err)
	}
	defer file.Close()

	totalChunks := int((total + int64(streamainChunkSize) - 1) / int64(streamainChunkSize))
	filename := filepath.Base(filePath)
	sentBytes := new(int64)

	if progress != nil {
		progress("Streamain", 0, total)
	}

	var link string
	for chunkIndex := 0; chunkIndex < totalChunks; chunkIndex++ {
		offset := int64(chunkIndex) * int64(streamainChunkSize)
		chunkLen := total - offset
		if chunkLen > int64(streamainChunkSize) {
			chunkLen = int64(streamainChunkSize)
		}

		buf := make([]byte, chunkLen)
		if _, err := io.ReadFull(file, buf); err != nil {
			return "", fmt.Errorf("read chunk %d: %w", chunkIndex, err)
		}

		lastChunk := chunkIndex == totalChunks-1
		etag, err := u.postChunkWithRetry(filename, mime, total, totalChunks, chunkIndex, offset, buf, csrf)
		if err != nil {
			return "", err
		}

		cur := atomic.AddInt64(sentBytes, int64(chunkLen))
		if progress != nil {
			reported := cur
			// Never report 100% from a chunk transfer — the body is only
			// complete once the final chunk's JSON is accepted.
			if reported >= total {
				reported = total - 1
			}
			if reported < 0 {
				reported = 0
			}
			progress("Streamain", reported, total)
		}
		if lastChunk {
			link = etag
		}
	}
	if link == "" {
		return "", fmt.Errorf("upload finished without a file_link response")
	}
	return link, nil
}

// postChunkWithRetry POSTs one chunk with retries. On the final chunk the
// JSON body carries file_link; intermediate chunks just need HTTP 200.
func (u *StreamainUploader) postChunkWithRetry(
	filename, mime string,
	total int64,
	totalChunks, chunkIndex int,
	offset int64,
	chunk []byte,
	csrf string,
) (string, error) {
	var lastErr error
	for attempt := 1; attempt <= streamainChunkRetries; attempt++ {
		body := &bytes.Buffer{}
		writer := multipart.NewWriter(body)
		filePart, err := writer.CreateFormFile("file", filename)
		if err != nil {
			return "", fmt.Errorf("create file part: %w", err)
		}
		if _, err := filePart.Write(chunk); err != nil {
			return "", fmt.Errorf("write chunk part: %w", err)
		}
		// Dropzone's chunk bookkeeping fields, same names the browser sends.
		writer.WriteField("dzchunkindex", fmt.Sprintf("%d", chunkIndex))
		writer.WriteField("dztotalfilesize", fmt.Sprintf("%d", total))
		writer.WriteField("dztotalchunkcount", fmt.Sprintf("%d", totalChunks))
		writer.WriteField("dzchunkbyteoffset", fmt.Sprintf("%d", offset))
		// Fields appended by Streamain's own "sending" handler on every chunk.
		writer.WriteField("size", fmt.Sprintf("%d", total))
		writer.WriteField("type", mime)
		writer.WriteField("upload_auto_delete", "0")
		if err := writer.Close(); err != nil {
			return "", fmt.Errorf("close multipart body: %w", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), streamainChunkTimeout)
		req, err := http.NewRequestWithContext(ctx, "POST", streamainUploadURL, body)
		if err != nil {
			cancel()
			return "", fmt.Errorf("create chunk %d request: %w", chunkIndex, err)
		}
		req.Header.Set("Content-Type", writer.FormDataContentType())
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUserAgent)
		req.Header.Set("X-CSRF-TOKEN", csrf)

		resp, err := u.client.Do(req)
		if err != nil {
			cancel()
			lastErr = fmt.Errorf("post chunk %d: %w", chunkIndex, err)
			if attempt < streamainChunkRetries {
				time.Sleep(fileHostRetryWait(attempt, ""))
				continue
			}
			return "", lastErr
		}

		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
			var out streamainUploadResponse
			if jsonErr := json.Unmarshal(bodyBytes, &out); jsonErr == nil {
				if out.Type == "success" && strings.TrimSpace(out.FileLink) != "" {
					return strings.TrimSpace(out.FileLink), nil
				}
				if out.Type != "" && out.Msg != "" {
					// A structured rejection is fatal for this attempt.
					return "", fmt.Errorf("streamain: upload rejected: %s", out.Msg)
				}
			}
			// Intermediate chunks respond 200 without the final JSON.
			if chunkIndex < totalChunks-1 {
				return "", nil
			}
			return "", fmt.Errorf("streamain: final chunk returned no file_link: %s", snippet(bodyBytes))
		}

		lastErr = fmt.Errorf("post chunk %d failed with status %d: %s", chunkIndex, resp.StatusCode, snippet(bodyBytes))
		retryable := resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode >= 500
		if !retryable {
			if resp.StatusCode == http.StatusForbidden {
				// CSRF/session expiry surfaces as 403/419; a fresh session on
				// the next whole-upload attempt fixes it.
				return "", lastErr
			}
			return "", lastErr
		}
		if attempt < streamainChunkRetries {
			time.Sleep(fileHostRetryWait(attempt, resp.Header.Get("Retry-After")))
		}
	}
	return "", lastErr
}
