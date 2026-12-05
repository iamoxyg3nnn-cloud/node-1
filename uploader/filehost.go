package uploader

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// fileHostAPIBase is a var so tests can point it at a fake server.
var fileHostAPIBase = "https://filehost.net/api"

// fileHostChunkedThreshold is the file size above which uploads switch from a
// single multipart POST to FileHost's resumable chunked upload API (/api/uploads/chunked).
// Matches FileHost's official client threshold (64 MB) and stays well below
// Cloudflare's 100 MB request-body cap. Overridden in tests.
var fileHostChunkedThreshold int64 = 64 * 1024 * 1024

const (
	fileHostDefaultChunkBytes int64 = 8 * 1024 * 1024
	fileHostChunkParallel           = 3
	fileHostChunkMaxRetries         = 5
	fileHostChunkTimeout            = 5 * time.Minute
	fileHostAPITimeout              = 60 * time.Second
)

var (
	errFileHostChunkSessionExpired  = errors.New("filehost: chunked upload session expired")
	errFileHostChunkEndpointMissing = errors.New("filehost: chunked upload endpoint unavailable")
)

// fileHostRedactedError keeps the original error in the chain while replacing
// the API key in the message. FileHost's upload-server URL embeds the key in
// its query string, so a bare *url.Error would write the credential into
// channel_logs (and from there into the UI) on any network failure.
type fileHostRedactedError struct {
	msg string
	err error
}

func (e *fileHostRedactedError) Error() string { return e.msg }
func (e *fileHostRedactedError) Unwrap() error { return e.err }

func redactFileHostSecret(err error, secret string) error {
	if err == nil || secret == "" {
		return err
	}
	return &fileHostRedactedError{msg: redactFileHostSecretString(err.Error(), secret), err: err}
}

func redactFileHostSecretString(s, secret string) string {
	if secret == "" {
		return s
	}
	return strings.ReplaceAll(s, secret, "<redacted>")
}

// fileHostCodeRe is an allowlist for plausible FileHost file codes.
var fileHostCodeRe = regexp.MustCompile(`^[A-Za-z0-9_-]{4,}$`)

// fileHostViewBase is the public site base used to build canonical view links.
var fileHostViewBase = "https://filehost.net"

// FileHostUploader handles uploading files to filehost.net.
type FileHostUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewFileHostUploader creates a new FileHost uploader instance. The API key
// may be a comma-separated list ("key1,key2,key3") to enable rotation when a
// key is invalidated or its storage quota is exhausted.
func NewFileHostUploader(apiKey string) *FileHostUploader {
	ring := buildRingFromEnv("FILEHOST_KEY", apiKey)
	if ring.count() == 0 {
		ring = buildRingFromEnv("FILEHOST_API_KEY", apiKey)
	}
	ring.host = "FileHost"
	return &FileHostUploader{
		keys: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
				DisableCompression:  true,
				DialContext:         (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

type fileHostServerResponse struct {
	Msg    string          `json:"msg"`
	Status int             `json:"status"`
	Result json.RawMessage `json:"result"`
}

func (r fileHostServerResponse) uploadServer() string {
	var s string
	if json.Unmarshal(r.Result, &s) == nil {
		return strings.TrimSpace(s)
	}
	var obj struct {
		UploadServer string `json:"upload_server"`
		URL          string `json:"url"`
	}
	if json.Unmarshal(r.Result, &obj) == nil {
		if v := strings.TrimSpace(obj.UploadServer); v != "" {
			return v
		}
		return strings.TrimSpace(obj.URL)
	}
	return ""
}

type fileHostFile struct {
	Filecode    string `json:"filecode"`
	DownloadURL string `json:"download_url"`
	URL         string `json:"url"`
	Title       string `json:"title"`
	Status      any    `json:"status"`
	Msg         string `json:"msg"`
}

type fileHostUploadResponse struct {
	Status int             `json:"status"`
	Msg    string          `json:"msg"`
	Result json.RawMessage `json:"result"`
}

func (r fileHostUploadResponse) fileCode() string {
	if len(r.Result) > 0 {
		var arr []fileHostFile
		if json.Unmarshal(r.Result, &arr) == nil {
			for _, f := range arr {
				if c := fileHostCode(f.Filecode); c != "" {
					return c
				}
				if c := fileHostCode(f.DownloadURL); c != "" {
					return c
				}
			}
		}
		var one fileHostFile
		if json.Unmarshal(r.Result, &one) == nil {
			if c := fileHostCode(one.Filecode); c != "" {
				return c
			}
			if c := fileHostCode(one.DownloadURL); c != "" {
				return c
			}
		}
		var s string
		if json.Unmarshal(r.Result, &s) == nil {
			return fileHostCode(s)
		}
	}
	return ""
}

func fileHostCode(v string) string {
	v = strings.TrimSpace(v)
	v = strings.TrimRight(v, "/")
	if v == "" {
		return ""
	}
	if i := strings.IndexAny(v, "?#"); i >= 0 {
		v = v[:i]
	}
	if i := strings.LastIndex(v, "/"); i >= 0 {
		v = v[i+1:]
	}
	v = strings.TrimSuffix(v, ".html")
	if !fileHostCodeRe.MatchString(v) {
		return ""
	}
	return v
}

// fileHostCanonicalURL returns an absolute FileHost URL only when it uses one
// of the site's current canonical routes (/v/<code> for videos, /f/<code> for
// other files, /e/<code> for embeds). The legacy bare /<code> form 404s since
// FileHost changed routing (verified 2026-11-15), so it is deliberately
// rejected and normalised from the code instead.
func fileHostCanonicalURL(v string) string {
	v = strings.TrimSpace(v)
	if !strings.HasPrefix(v, "http://") && !strings.HasPrefix(v, "https://") {
		return ""
	}
	u, err := url.Parse(v)
	if err != nil {
		return ""
	}
	segs := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(segs) >= 2 && (segs[0] == "v" || segs[0] == "f" || segs[0] == "e") {
		return v
	}
	return ""
}

// fileLink prefers the URL FileHost itself returned. The site decides /v/ vs
// /f/ by kind (a .mp4 is a video, anything else is a file), so rebuilding the
// path from the code alone produces 404 links for non-video uploads.
func (r fileHostUploadResponse) fileLink() string {
	if len(r.Result) == 0 {
		return ""
	}
	var arr []fileHostFile
	if json.Unmarshal(r.Result, &arr) == nil {
		for _, f := range arr {
			if link := fileHostCanonicalURL(f.URL); link != "" {
				return link
			}
			if link := fileHostCanonicalURL(f.DownloadURL); link != "" {
				return link
			}
		}
	}
	var one fileHostFile
	if json.Unmarshal(r.Result, &one) == nil {
		if link := fileHostCanonicalURL(one.URL); link != "" {
			return link
		}
		if link := fileHostCanonicalURL(one.DownloadURL); link != "" {
			return link
		}
	}
	return ""
}

func (u *FileHostUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

func (u *FileHostUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("FileHost API key not configured")
	}

	fi, statErr := os.Stat(filePath)
	useChunked := statErr == nil && fi.Size() > fileHostChunkedThreshold

	release, ok := acquireHostSem("FileHost")
	if !ok {
		return "", fmt.Errorf("filehost: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	var bodyFullySent bool
	wrapped := func(host string, current, total int64) {
		if total > 0 && current >= total {
			bodyFullySent = true
		}
		if progress != nil {
			progress(host, current, total)
		}
	}

	var lastErr error
	// lastKeyErr keeps the most recent quota/auth rejection so the terminal
	// error can say why every key failed instead of degrading to a generic
	// "all attempts failed" (which the fleet cannot classify).
	var lastKeyErr error
	keyAttempts := u.keys.count()
	if keyAttempts < 1 {
		keyAttempts = 1
	}
	maxAttempts := 3

	for k := 0; k < keyAttempts; k++ {
		key := u.keys.current()

		if useChunked {
			downloadLink, err := u.uploadChunked(filePath, fi, key, progress)
			if err == nil {
				return downloadLink, nil
			}
			lastErr = fmt.Errorf("chunked upload: %w", err)
			// Per-file constraints come first: a 413 must never be mistaken for
			// a dead key or for account-wide quota (isFileHostQuotaError matches
			// bare "storage"/"disk").
			if isFileHostSizeLimitError(err) {
				return "", lastErr
			}
			if isFileHostQuotaError(err) {
				u.keys.rotateReason("storage quota full")
				lastKeyErr = lastErr
				lastErr = nil
				continue
			}
			if isFileHostAuthError(err) {
				u.keys.rotateReason("key rejected (auth failed)")
				lastKeyErr = lastErr
				lastErr = nil
				continue
			}
			continue
		}

		for attempt := 1; attempt <= maxAttempts; attempt++ {
			// A previous attempt's full-send marker must not leak into this one:
			// attempt 1 can finish the body and still be retried (for example
			// after a 429), and a later partial send would then look "complete".
			bodyFullySent = false
			if attempt > 1 {
				time.Sleep(uploadBackoff(attempt-2, lastErr))
			}

			downloadLink, err := u.uploadFile(filePath, key, wrapped)
			if err != nil {
				lastErr = fmt.Errorf("upload file: %w", err)
				if isFileHostSizeLimitError(err) {
					// Fallback to chunked upload when the single-POST server
					// hits Cloudflare's 100 MB cap on a <=64 MB file.
					if statErr == nil && fi.Size() > 0 {
						bodyFullySent = false
						chunkLink, chunkErr := u.uploadChunked(filePath, fi, key, progress)
						if chunkErr == nil {
							return chunkLink, nil
						}
						if !errors.Is(chunkErr, errFileHostChunkEndpointMissing) {
							lastErr = fmt.Errorf("chunked fallback: %w", chunkErr)
						}
					}
					return "", lastErr
				}
				if isFileHostQuotaError(err) {
					bodyFullySent = false
					u.keys.rotateReason("storage quota full")
					lastKeyErr = lastErr
					lastErr = nil
					break
				}
				if isFileHostAuthError(err) {
					bodyFullySent = false
					u.keys.rotateReason("key rejected (auth failed)")
					lastKeyErr = lastErr
					lastErr = nil
					break
				}
				if isFileHostProcessingError(err) {
					bodyFullySent = false
					time.Sleep(30 * time.Second)
					continue
				}
				if bodyFullySent {
					return "", lastErr
				}
				if isUploadRateLimited(err) {
					time.Sleep(uploadBackoff(attempt, err))
					lastErr = nil
					continue
				}
				continue
			}

			return downloadLink, nil
		}
	}

	if lastErr != nil {
		return "", lastErr
	}
	if lastKeyErr != nil {
		// Every key was rejected for quota/auth. Use the shared "all keys
		// exhausted" wording so the fleet-wide key backoff and the operator
		// alert fire for FileHost the same way they do for VOE/Dood/Lulu.
		return "", fmt.Errorf("FileHost upload failed: all keys exhausted, last: %w", lastKeyErr)
	}
	return "", fmt.Errorf("all FileHost attempts failed")
}

func isFileHostProcessingError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "processing") ||
		strings.Contains(msg, "too many videos")
}

func isFileHostAuthError(err error) bool {
	if err == nil || isFileHostProcessingError(err) || isFileHostQuotaError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "invalid key") ||
		strings.Contains(msg, "invalid api key") ||
		strings.Contains(msg, "invalid_api_key") ||
		strings.Contains(msg, "api key is invalid") ||
		strings.Contains(msg, "key is invalid") ||
		strings.Contains(msg, "wrong api key") ||
		strings.Contains(msg, "wrong auth") ||
		strings.Contains(msg, "wrong_auth") ||
		strings.Contains(msg, "authentication failed") ||
		strings.Contains(msg, "unauthorized") ||
		strings.Contains(msg, "status not ok: 403") ||
		strings.Contains(msg, "status 403") ||
		strings.Contains(msg, "status: 403") ||
		strings.Contains(msg, "http 403") ||
		strings.Contains(msg, "status not ok: 401") ||
		strings.Contains(msg, "status 401") ||
		strings.Contains(msg, "status: 401") ||
		strings.Contains(msg, "http 401") ||
		strings.Contains(msg, "forbidden")
}

func isFileHostSizeLimitError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "413") ||
		strings.Contains(msg, "payload too large") ||
		strings.Contains(msg, "entity too large") ||
		strings.Contains(msg, "cloudflare 100mb limit")
}

func isFileHostQuotaError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "507") ||
		strings.Contains(msg, "insufficient storage") ||
		strings.Contains(msg, "storage") ||
		strings.Contains(msg, "disk") ||
		strings.Contains(msg, "quota") ||
		strings.Contains(msg, "not enough space") ||
		strings.Contains(msg, "no space left") ||
		strings.Contains(msg, "daily upload limit") ||
		strings.Contains(msg, "upload limit") ||
		strings.Contains(msg, "limit reached") ||
		strings.Contains(msg, "over capacity")
}

func (u *FileHostUploader) getUploadServer(key string) (string, error) {
	// Send the key as a header instead of a query parameter: the query-string
	// form puts the secret into the request URL, and *url.Error embeds that URL
	// in every network-failure message. FileHost accepts either form.
	req, err := http.NewRequest("GET", fileHostAPIBase+"/upload/server", nil)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("X-API-Key", key)
	req.Header.Set("User-Agent", defaultUserAgent)
	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("request upload server: %w", redactFileHostSecret(err, key))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("get upload server failed with status %d: %s", resp.StatusCode, redactFileHostSecretString(string(bodyBytes), key))
	}

	var serverResp fileHostServerResponse
	if err := json.NewDecoder(resp.Body).Decode(&serverResp); err != nil {
		return "", fmt.Errorf("decode server response: %w", err)
	}

	server := serverResp.uploadServer()
	if serverResp.Status != 200 || server == "" {
		msg := strings.TrimSpace(serverResp.Msg)
		if msg == "" {
			msg = "empty upload server"
		}
		return "", fmt.Errorf("server status not ok: %d (msg: %s)", serverResp.Status, msg)
	}

	return server, nil
}

func (u *FileHostUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	uploadServer, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"key": key, "api_key": key},
		"file", filePath, "FileHost", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", uploadServer, body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLen

	resp, err := u.client.Do(req)
	if err != nil {
		// The upload-server URL returned by FileHost carries ?key=<secret>;
		// redact it before the error is logged anywhere.
		return "", fmt.Errorf("do request: %w", redactFileHostSecret(err, key))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		if resp.StatusCode == http.StatusRequestEntityTooLarge {
			return "", fmt.Errorf("upload failed with status 413: file exceeds Cloudflare 100MB limit: %s", snippet(bodyBytes))
		}
		return "", fmt.Errorf("upload failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var uploadResp fileHostUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	link := uploadResp.fileLink()
	if link == "" {
		// Fall back to the code and the video route. This keeps the old
		// behaviour for responses that only carry a code.
		if code := uploadResp.fileCode(); code != "" {
			link = fileHostViewBase + "/v/" + code
		}
	}
	if link == "" {
		msg := strings.TrimSpace(uploadResp.Msg)
		if msg == "" {
			msg = "no file code in response"
		}
		return "", fmt.Errorf("upload rejected: status %d (msg: %s)", uploadResp.Status, msg)
	}
	if uploadResp.Status != 200 {
		msg := strings.TrimSpace(uploadResp.Msg)
		if msg == "" {
			msg = "unexpected status"
		}
		return "", fmt.Errorf("upload failed: status %d (msg: %s)", uploadResp.Status, msg)
	}

	return link, nil
}

type fileHostChunkedStartReq struct {
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	Modified int64  `json:"modified"`
	FolderID string `json:"folder_id"`
	Title    string `json:"title"`
}

type fileHostChunkedStartResp struct {
	Status        string `json:"status"`
	Message       string `json:"message"`
	Msg           string `json:"msg"`
	UploadID      string `json:"upload_id"`
	ChunkBytes    int64  `json:"chunk_bytes"`
	ChunkCount    int    `json:"chunk_count"`
	ReceivedBytes int64  `json:"received_bytes"`
	Missing       []int  `json:"missing"`
	Resumed       bool   `json:"resumed"`
	ChunkURL      string `json:"chunk_url"`
	ChunkToken    string `json:"chunk_token"`
}

type fileHostChunkedCompleteResp struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	Msg     string `json:"msg"`
	Code    string `json:"code"`
	Kind    string `json:"kind"`
	Missing []int  `json:"missing"`
	Video   *struct {
		PublicID string `json:"public_id"`
		WatchURL string `json:"watch_url"`
	} `json:"video"`
	File *struct {
		ID  string `json:"id"`
		URL string `json:"url"`
	} `json:"file"`
}

func (r fileHostChunkedCompleteResp) resolvedCode() string {
	if c := fileHostCode(r.Code); c != "" {
		return c
	}
	if r.Video != nil {
		if c := fileHostCode(r.Video.PublicID); c != "" {
			return c
		}
		if c := fileHostCode(r.Video.WatchURL); c != "" {
			return c
		}
	}
	if r.File != nil {
		if c := fileHostCode(r.File.ID); c != "" {
			return c
		}
	}
	return ""
}

// resolvedLink returns the link FileHost itself advertises: watch_url for
// videos, file.url for every other kind. Rebuilding the path from the code
// alone yields /v/<code>, which 404s for kind:"file" (confirmed live: a .txt
// upload returns https://filehost.net/f/<code>).
func (r fileHostChunkedCompleteResp) resolvedLink() string {
	if r.Video != nil {
		if link := fileHostCanonicalURL(r.Video.WatchURL); link != "" {
			return link
		}
	}
	if r.File != nil {
		if link := fileHostCanonicalURL(r.File.URL); link != "" {
			return link
		}
	}
	if c := r.resolvedCode(); c != "" {
		return fileHostViewBase + "/v/" + c
	}
	return ""
}

func fileHostChunkLength(total, chunkBytes int64, idx int) int64 {
	if idx < 0 || chunkBytes <= 0 {
		return 0
	}
	offset := int64(idx) * chunkBytes
	if offset >= total {
		return 0
	}
	rem := total - offset
	if rem > chunkBytes {
		return chunkBytes
	}
	return rem
}

func fileHostJoinChunkURL(chunkURL, uploadID string, idx int) string {
	if chunkURL != "" {
		if !strings.HasSuffix(chunkURL, "/") && !strings.Contains(chunkURL, "?") {
			chunkURL += "/"
		}
		return chunkURL + strconv.Itoa(idx)
	}
	return fmt.Sprintf("%s/uploads/chunked/%s/%d", fileHostAPIBase, url.PathEscape(uploadID), idx)
}

func fileHostRetryWait(attempt int, retryAfterHeader string) time.Duration {
	if s := strings.TrimSpace(retryAfterHeader); s != "" {
		if secs, err := strconv.Atoi(s); err == nil && secs > 0 {
			d := time.Duration(secs) * time.Second
			if d > 60*time.Second {
				return 60 * time.Second
			}
			return d
		}
	}
	d := time.Second << uint(attempt-1)
	if d > 30*time.Second {
		return 30 * time.Second
	}
	return d
}

func fileHostParseChunkError(action string, statusCode int, body []byte, hdr http.Header) error {
	var parsed struct {
		Message string `json:"message"`
		Msg     string `json:"msg"`
	}
	var detail string
	if json.Unmarshal(body, &parsed) == nil {
		if m := strings.TrimSpace(parsed.Message); m != "" {
			detail = m
		} else if m := strings.TrimSpace(parsed.Msg); m != "" {
			detail = m
		}
	}
	if detail == "" {
		detail = snippet(body)
	}
	if statusCode == http.StatusTooManyRequests && hdr != nil && strings.TrimSpace(hdr.Get("X-UploadRemaining-Day")) == "0" {
		if detail == "" {
			detail = "daily upload limit reached"
		} else {
			detail += " (daily upload limit reached)"
		}
	}
	if detail == "" {
		return fmt.Errorf("%s failed with status %d", action, statusCode)
	}
	return fmt.Errorf("%s failed with status %d: %s", action, statusCode, detail)
}

type chunkProgressReader struct {
	host         string
	r            io.Reader
	sentTotal    *int64
	total        int64
	bytesAdded   int64
	lastReported int64
	progress     ProgressFunc
}

func (c *chunkProgressReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.bytesAdded += int64(n)
		cur := atomic.AddInt64(c.sentTotal, int64(n))
		if c.progress != nil && (cur-c.lastReported >= 256*1024 || cur >= c.total) {
			c.lastReported = cur
			// Never report 100% from a chunk transfer. MultiHostUploader treats
			// progress==total as "the complete body reached the host" and then
			// refuses to retry that file for 10 minutes. For a chunked upload
			// the body is only delivered once /complete succeeds, which reports
			// total itself in completeChunkedUpload.
			if cur >= c.total {
				cur = c.total - 1
			}
			if cur < 0 {
				cur = 0
			}
			host := c.host
			if host == "" {
				host = "FileHost"
			}
			c.progress(host, cur, c.total)
		}
	}
	return n, err
}

func (u *FileHostUploader) uploadChunked(filePath string, fi os.FileInfo, key string, progress ProgressFunc) (string, error) {
	if fi == nil {
		var err error
		fi, err = os.Stat(filePath)
		if err != nil {
			return "", fmt.Errorf("stat file: %w", err)
		}
	}
	total := fi.Size()
	if total <= 0 {
		return "", fmt.Errorf("filehost: empty file cannot be uploaded")
	}

	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("open file: %w", err)
	}
	defer file.Close()

	name := filepath.Base(filePath)
	modified := fi.ModTime().Unix()

	for sessionAttempt := 0; sessionAttempt < 2; sessionAttempt++ {
		startResp, err := u.startChunkedUpload(key, name, total, modified)
		if err != nil {
			return "", err
		}

		chunkBytes := startResp.ChunkBytes
		if chunkBytes <= 0 {
			chunkBytes = fileHostDefaultChunkBytes
		}

		var missingBytes int64
		for _, idx := range startResp.Missing {
			missingBytes += fileHostChunkLength(total, chunkBytes, idx)
		}
		sentBytes := total - missingBytes
		if sentBytes < 0 {
			sentBytes = 0
		}
		// Report the resumed baseline, but never 100%: that is reserved for a
		// successful /complete (see chunkProgressReader for the same rule).
		if progress != nil && sentBytes < total {
			progress("FileHost", sentBytes, total)
		}

		if len(startResp.Missing) > 0 {
			err = u.uploadMissingChunks(file, total, chunkBytes, key, startResp, startResp.Missing, &sentBytes, progress)
			if errors.Is(err, errFileHostChunkSessionExpired) && sessionAttempt == 0 {
				continue
			}
			if err != nil {
				return "", err
			}
		}

		link, err := u.completeChunkedUpload(file, total, chunkBytes, key, startResp, &sentBytes, progress)
		if errors.Is(err, errFileHostChunkSessionExpired) && sessionAttempt == 0 {
			continue
		}
		if err != nil {
			return "", err
		}
		return link, nil
	}

	return "", fmt.Errorf("filehost: chunked upload failed after session restart")
}

func (u *FileHostUploader) startChunkedUpload(key, name string, size, modified int64) (*fileHostChunkedStartResp, error) {
	payload := fileHostChunkedStartReq{
		Name:     name,
		Size:     size,
		Modified: modified,
		FolderID: "0",
		Title:    name,
	}
	rawReq, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal chunked start: %w", err)
	}

	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), fileHostAPITimeout)
		req, err := http.NewRequestWithContext(ctx, "POST", fileHostAPIBase+"/uploads/chunked", bytes.NewReader(rawReq))
		if err != nil {
			cancel()
			return nil, fmt.Errorf("create chunked start request: %w", err)
		}
		req.Header.Set("X-API-Key", key)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUserAgent)

		resp, err := u.client.Do(req)
		if err != nil {
			cancel()
			lastErr = fmt.Errorf("start chunked upload: %w", err)
			if attempt < 3 {
				time.Sleep(fileHostRetryWait(attempt, ""))
				continue
			}
			return nil, lastErr
		}

		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusNotFound {
			return nil, errFileHostChunkEndpointMissing
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			lastErr = fileHostParseChunkError("start chunked upload", resp.StatusCode, bodyBytes, resp.Header)
			if isFileHostQuotaError(lastErr) {
				return nil, lastErr
			}
			if attempt < 3 {
				time.Sleep(fileHostRetryWait(attempt, resp.Header.Get("Retry-After")))
				continue
			}
			return nil, lastErr
		}
		if resp.StatusCode >= 400 {
			err := fileHostParseChunkError("start chunked upload", resp.StatusCode, bodyBytes, resp.Header)
			if resp.StatusCode == http.StatusForbidden && isFileHostProcessingError(err) && attempt < 3 {
				lastErr = err
				time.Sleep(fileHostRetryWait(attempt, resp.Header.Get("Retry-After")))
				continue
			}
			return nil, err
		}

		var startResp fileHostChunkedStartResp
		if err := json.Unmarshal(bodyBytes, &startResp); err != nil {
			return nil, fmt.Errorf("decode chunked start response: %w", err)
		}
		if startResp.Status != "ok" || startResp.UploadID == "" {
			return nil, fileHostParseChunkError("start chunked upload", resp.StatusCode, bodyBytes, resp.Header)
		}
		return &startResp, nil
	}
	return nil, lastErr
}

func (u *FileHostUploader) uploadMissingChunks(
	file *os.File,
	total, chunkBytes int64,
	key string,
	startResp *fileHostChunkedStartResp,
	missing []int,
	sentBytes *int64,
	progress ProgressFunc,
) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	jobs := make(chan int, len(missing))
	for _, idx := range missing {
		jobs <- idx
	}
	close(jobs)

	workers := fileHostChunkParallel
	if len(missing) < workers {
		workers = len(missing)
	}
	if workers < 1 {
		return nil
	}

	var firstErr error
	var errOnce sync.Once
	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := u.uploadChunkWithRetry(ctx, file, total, chunkBytes, key, startResp, idx, sentBytes, progress); err != nil {
					setErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (u *FileHostUploader) uploadChunkWithRetry(
	ctx context.Context,
	file *os.File,
	total, chunkBytes int64,
	key string,
	startResp *fileHostChunkedStartResp,
	idx int,
	sentBytes *int64,
	progress ProgressFunc,
) error {
	partLen := fileHostChunkLength(total, chunkBytes, idx)
	if partLen <= 0 {
		return nil
	}
	offset := int64(idx) * chunkBytes
	partURL := fileHostJoinChunkURL(startResp.ChunkURL, startResp.UploadID, idx)

	var lastErr error
	for attempt := 1; attempt <= fileHostChunkMaxRetries; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		reqCtx, cancel := context.WithTimeout(ctx, fileHostChunkTimeout)
		sr := io.NewSectionReader(file, offset, partLen)
		pr := &chunkProgressReader{
			r:         sr,
			sentTotal: sentBytes,
			total:     total,
			progress:  progress,
		}

		req, err := http.NewRequestWithContext(reqCtx, "POST", partURL, pr)
		if err != nil {
			cancel()
			return fmt.Errorf("create chunk %d request: %w", idx, err)
		}
		if startResp.ChunkToken != "" {
			req.Header.Set("X-Upload-Token", startResp.ChunkToken)
		} else {
			req.Header.Set("X-API-Key", key)
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUserAgent)
		req.ContentLength = partLen

		resp, err := u.client.Do(req)
		if err != nil {
			cancel()
			if pr.bytesAdded > 0 {
				atomic.AddInt64(sentBytes, -pr.bytesAdded)
			}
			lastErr = fmt.Errorf("send chunk %d: %w", idx, err)
			if attempt < fileHostChunkMaxRetries && ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(fileHostRetryWait(attempt, "")):
				}
				continue
			}
			return lastErr
		}

		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
			var ack struct {
				Status string `json:"status"`
			}
			if len(bodyBytes) == 0 || json.Unmarshal(bodyBytes, &ack) != nil || ack.Status == "" || ack.Status == "ok" {
				return nil
			}
			err = fileHostParseChunkError(fmt.Sprintf("chunk %d", idx), resp.StatusCode, bodyBytes, resp.Header)
		} else if resp.StatusCode == http.StatusNotFound {
			if pr.bytesAdded > 0 {
				atomic.AddInt64(sentBytes, -pr.bytesAdded)
			}
			return errFileHostChunkSessionExpired
		} else {
			err = fileHostParseChunkError(fmt.Sprintf("chunk %d", idx), resp.StatusCode, bodyBytes, resp.Header)
		}

		if pr.bytesAdded > 0 {
			atomic.AddInt64(sentBytes, -pr.bytesAdded)
		}
		lastErr = err

		retryable := resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode == http.StatusTooManyRequests ||
			(resp.StatusCode >= 500 && resp.StatusCode != http.StatusInsufficientStorage)
		if !retryable || isFileHostQuotaError(err) || isFileHostAuthError(err) {
			return err
		}
		if attempt < fileHostChunkMaxRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(fileHostRetryWait(attempt, resp.Header.Get("Retry-After"))):
			}
		}
	}
	return lastErr
}

func (u *FileHostUploader) completeChunkedUpload(
	file *os.File,
	total, chunkBytes int64,
	key string,
	startResp *fileHostChunkedStartResp,
	sentBytes *int64,
	progress ProgressFunc,
) (string, error) {
	completeURL := fmt.Sprintf("%s/uploads/chunked/%s/complete", fileHostAPIBase, url.PathEscape(startResp.UploadID))

	for round := 0; round < 3; round++ {
		ctx, cancel := context.WithTimeout(context.Background(), fileHostAPITimeout)
		req, err := http.NewRequestWithContext(ctx, "POST", completeURL, http.NoBody)
		if err != nil {
			cancel()
			return "", fmt.Errorf("create chunked complete request: %w", err)
		}
		req.Header.Set("X-API-Key", key)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUserAgent)

		resp, err := u.client.Do(req)
		if err != nil {
			cancel()
			if round < 2 {
				time.Sleep(fileHostRetryWait(round+1, ""))
				continue
			}
			return "", fmt.Errorf("complete chunked upload: %w", err)
		}

		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusNotFound {
			return "", errFileHostChunkSessionExpired
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			err := fileHostParseChunkError("complete chunked upload", resp.StatusCode, bodyBytes, resp.Header)
			if round < 2 && !isFileHostQuotaError(err) {
				time.Sleep(fileHostRetryWait(round+1, resp.Header.Get("Retry-After")))
				continue
			}
			return "", err
		}

		var completeResp fileHostChunkedCompleteResp
		if err := json.Unmarshal(bodyBytes, &completeResp); err != nil {
			if resp.StatusCode >= 400 {
				return "", fileHostParseChunkError("complete chunked upload", resp.StatusCode, bodyBytes, resp.Header)
			}
			return "", fmt.Errorf("decode chunked complete response: %w", err)
		}

		if resp.StatusCode == http.StatusConflict && len(completeResp.Missing) > 0 && round < 2 {
			if err := u.uploadMissingChunks(file, total, chunkBytes, key, startResp, completeResp.Missing, sentBytes, progress); err != nil {
				return "", err
			}
			continue
		}

		if resp.StatusCode >= 400 || completeResp.Status != "ok" {
			return "", fileHostParseChunkError("complete chunked upload", resp.StatusCode, bodyBytes, resp.Header)
		}

		link := completeResp.resolvedLink()
		if link == "" {
			return "", fmt.Errorf("complete chunked upload: no file link in response: %s", snippet(bodyBytes))
		}
		if progress != nil {
			progress("FileHost", total, total)
		}
		return link, nil
	}

	return "", fmt.Errorf("complete chunked upload: missing chunks persisted across retries")
}
