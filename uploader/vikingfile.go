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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// vikingFileAPIBase and vikingFileViewBase are vars so unit tests can point them
// at an httptest server without touching the live service.
var (
	vikingFileAPIBase  = "https://vikingfile.com/api"
	vikingFileViewBase = "https://vikingfile.com"
)

const (
	vikingFileMaxParallel    = 3
	vikingFilePartMaxRetries = 4
	vikingFilePartTimeout    = 15 * time.Minute
	vikingFileAPITimeout     = 60 * time.Second
)

// VikingFileUploader handles anonymous multi-GB uploads to vikingfile.com
// via its presigned S3 multipart API (no account or API key required).
type VikingFileUploader struct {
	client *http.Client
}

// NewVikingFileUploader creates a new anonymous VikingFile uploader instance.
func NewVikingFileUploader() *VikingFileUploader {
	return &VikingFileUploader{
		client: &http.Client{
			Timeout: 120 * time.Minute,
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

type vikingFileUploadURLResponse struct {
	UploadID    string   `json:"uploadId"`
	Key         string   `json:"key"`
	PartSize    int64    `json:"partSize"`
	NumberParts int      `json:"numberParts"`
	URLs        []string `json:"urls"`
	Error       string   `json:"error"`
	Message     string   `json:"message"`
}

// vikingFileInt64 accepts a JSON number that the API may instead encode as a
// quoted string. VikingFile's complete-upload response returns size as e.g.
// "12345", which made every upload fail at the final step with
// `cannot unmarshal string into Go struct field ...size of type int64`.
type vikingFileInt64 int64

func (n *vikingFileInt64) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		*n = 0
		return nil
	}
	if strings.HasPrefix(s, `"`) {
		var quoted string
		if err := json.Unmarshal(data, &quoted); err != nil {
			return err
		}
		s = strings.TrimSpace(quoted)
	}
	if s == "" {
		*n = 0
		return nil
	}
	if v, err := strconv.ParseInt(s, 10, 64); err == nil {
		*n = vikingFileInt64(v)
		return nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return fmt.Errorf("invalid integer %q: %w", s, err)
	}
	*n = vikingFileInt64(f)
	return nil
}

type vikingFileCompleteResponse struct {
	Name    string          `json:"name"`
	Size    vikingFileInt64 `json:"size"`
	Hash    string          `json:"hash"`
	URL     string          `json:"url"`
	Error   string          `json:"error"`
	Message string          `json:"message"`
}

// Upload uploads a file anonymously to VikingFile and returns its public watch/download URL.
func (u *VikingFileUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file anonymously to VikingFile via presigned multipart
// PUTs and reports progress through fn.
func (u *VikingFileUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	release, ok := acquireHostSem("VikingFile")
	if !ok {
		return "", fmt.Errorf("vikingfile: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("vikingfile: stat file: %w", err)
	}
	if fi.Size() <= 0 {
		return "", fmt.Errorf("vikingfile: empty file cannot be uploaded")
	}

	var lastErr error
	maxAttempts := 2
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}

		startResp, err := u.getUploadURL(fi.Size())
		if err != nil {
			lastErr = fmt.Errorf("get upload url: %w", err)
			if isUploadRateLimited(err) {
				time.Sleep(uploadBackoff(attempt, err))
				lastErr = nil
			}
			continue
		}

		etags, err := u.uploadParts(filePath, fi.Size(), startResp, progress)
		if err != nil {
			lastErr = fmt.Errorf("upload parts: %w", err)
			if isUploadRateLimited(err) {
				time.Sleep(uploadBackoff(attempt, err))
				lastErr = nil
			}
			continue
		}

		link, err := u.completeUpload(startResp.Key, startResp.UploadID, filepath.Base(filePath), etags)
		if err != nil {
			lastErr = fmt.Errorf("complete upload: %w", err)
			if isUploadRateLimited(err) {
				time.Sleep(uploadBackoff(attempt, err))
				lastErr = nil
			}
			continue
		}

		if progress != nil {
			progress("VikingFile", fi.Size(), fi.Size())
		}
		return link, nil
	}

	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("all VikingFile upload attempts failed")
}

func (u *VikingFileUploader) getUploadURL(size int64) (*vikingFileUploadURLResponse, error) {
	form := url.Values{}
	form.Set("size", strconv.FormatInt(size, 10))

	ctx, cancel := context.WithTimeout(context.Background(), vikingFileAPITimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", vikingFileAPIBase+"/get-upload-url", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", defaultUserAgent)

	resp, err := u.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request upload url: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get-upload-url failed with status %d: %s", resp.StatusCode, snippet(bodyBytes))
	}

	var out vikingFileUploadURLResponse
	if err := json.Unmarshal(bodyBytes, &out); err != nil {
		return nil, fmt.Errorf("decode get-upload-url response: %w", err)
	}
	if out.Error != "" {
		return nil, fmt.Errorf("get-upload-url rejected: %s", out.Error)
	}
	if out.UploadID == "" || out.Key == "" || out.PartSize <= 0 || len(out.URLs) == 0 {
		return nil, fmt.Errorf("incomplete get-upload-url response: %s", snippet(bodyBytes))
	}
	return &out, nil
}

func (u *VikingFileUploader) uploadParts(filePath string, total int64, startResp *vikingFileUploadURLResponse, progress ProgressFunc) ([]string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("open file: %w", err)
	}
	defer file.Close()

	numParts := len(startResp.URLs)
	etags := make([]string, numParts)
	var sentBytes int64

	if progress != nil {
		progress("VikingFile", 0, total)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	jobs := make(chan int, numParts)
	for i := 0; i < numParts; i++ {
		jobs <- i
	}
	close(jobs)

	workers := vikingFileMaxParallel
	if numParts < workers {
		workers = numParts
	}
	if workers < 1 {
		workers = 1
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
				offset := int64(idx) * startResp.PartSize
				if offset >= total {
					continue
				}
				partLen := total - offset
				if idx < numParts-1 && partLen > startResp.PartSize {
					partLen = startResp.PartSize
				}
				etag, err := u.uploadPartWithRetry(ctx, file, startResp.URLs[idx], idx+1, offset, partLen, total, &sentBytes, progress)
				if err != nil {
					setErr(err)
					return
				}
				etags[idx] = etag
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	return etags, nil
}

func (u *VikingFileUploader) uploadPartWithRetry(
	ctx context.Context,
	file *os.File,
	partURL string,
	partNum int,
	offset, partLen, total int64,
	sentBytes *int64,
	progress ProgressFunc,
) (string, error) {
	var lastErr error
	for attempt := 1; attempt <= vikingFilePartMaxRetries; attempt++ {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}

		reqCtx, cancel := context.WithTimeout(ctx, vikingFilePartTimeout)
		sr := io.NewSectionReader(file, offset, partLen)
		pr := &chunkProgressReader{
			host:      "VikingFile",
			r:         sr,
			sentTotal: sentBytes,
			total:     total,
			progress:  progress,
		}

		req, err := http.NewRequestWithContext(reqCtx, "PUT", partURL, pr)
		if err != nil {
			cancel()
			return "", fmt.Errorf("create part %d request: %w", partNum, err)
		}
		req.Header.Set("User-Agent", defaultUserAgent)
		req.ContentLength = partLen

		resp, err := u.client.Do(req)
		if err != nil {
			cancel()
			if pr.bytesAdded > 0 {
				atomic.AddInt64(sentBytes, -pr.bytesAdded)
			}
			lastErr = fmt.Errorf("put part %d: %w", partNum, err)
			if attempt < vikingFilePartMaxRetries && ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return "", ctx.Err()
				case <-time.After(fileHostRetryWait(attempt, "")):
				}
				continue
			}
			return "", lastErr
		}

		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
		etag := strings.Trim(strings.TrimSpace(resp.Header.Get("ETag")), "\"")
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
			if etag == "" {
				return "", fmt.Errorf("part %d response missing ETag header", partNum)
			}
			return etag, nil
		}

		if pr.bytesAdded > 0 {
			atomic.AddInt64(sentBytes, -pr.bytesAdded)
		}
		lastErr = fmt.Errorf("put part %d failed with status %d: %s", partNum, resp.StatusCode, snippet(bodyBytes))
		retryable := resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode >= 500
		if !retryable {
			return "", lastErr
		}
		if attempt < vikingFilePartMaxRetries {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(fileHostRetryWait(attempt, resp.Header.Get("Retry-After"))):
			}
		}
	}
	return "", lastErr
}

func (u *VikingFileUploader) completeUpload(key, uploadID, filename string, etags []string) (string, error) {
	form := url.Values{}
	form.Set("key", key)
	form.Set("uploadId", uploadID)
	form.Set("name", filename)
	form.Set("user", "")
	for i, etag := range etags {
		if etag == "" {
			continue
		}
		form.Set(fmt.Sprintf("parts[%d][PartNumber]", i), strconv.Itoa(i+1))
		form.Set(fmt.Sprintf("parts[%d][ETag]", i), etag)
	}

	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), vikingFileAPITimeout)
		req, err := http.NewRequestWithContext(ctx, "POST", vikingFileAPIBase+"/complete-upload", strings.NewReader(form.Encode()))
		if err != nil {
			cancel()
			return "", fmt.Errorf("create complete-upload request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUserAgent)

		resp, err := u.client.Do(req)
		if err != nil {
			cancel()
			lastErr = fmt.Errorf("complete-upload request: %w", err)
			if attempt < 3 {
				time.Sleep(fileHostRetryWait(attempt, ""))
				continue
			}
			return "", lastErr
		}

		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("complete-upload failed with status %d: %s", resp.StatusCode, snippet(bodyBytes))
			if attempt < 3 {
				time.Sleep(fileHostRetryWait(attempt, resp.Header.Get("Retry-After")))
				continue
			}
			return "", lastErr
		}
		if resp.StatusCode >= 400 {
			return "", fmt.Errorf("complete-upload failed with status %d: %s", resp.StatusCode, snippet(bodyBytes))
		}

		var out vikingFileCompleteResponse
		if err := json.Unmarshal(bodyBytes, &out); err != nil {
			return "", fmt.Errorf("decode complete-upload response: %w", err)
		}
		if out.Error != "" {
			return "", fmt.Errorf("complete-upload rejected: %s", out.Error)
		}
		link := strings.TrimSpace(out.URL)
		if link == "" && strings.TrimSpace(out.Hash) != "" {
			link = vikingFileViewBase + "/f/" + strings.TrimSpace(out.Hash)
		}
		if link == "" {
			return "", fmt.Errorf("complete-upload returned no URL: %s", snippet(bodyBytes))
		}
		return link, nil
	}
	return "", lastErr
}
