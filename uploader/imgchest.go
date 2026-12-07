package uploader

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// imgChestAPIBase is the upload endpoint (a var so
// tests can point it at an httptest server).
var imgChestAPIBase = "https://api.imgchest.com/v1/post"

// ImgChestUploader handles uploading images to imgchest.com.
// Requires a personal access token (created from profile > security tab).
// Supports adult/NSFW content (nsfw flag in API). Permanent hosting.
// CDN URLs: https://cdn.imgchest.com/files/{id}.{ext}
type ImgChestUploader struct {
	client *http.Client
	token  string
}

// imgChestResponse is the JSON response from the imgchest.com API.
type imgChestResponse struct {
	Data struct {
		ID     string `json:"id"`
		Title  string `json:"title"`
		Images []struct {
			ID   string `json:"id"`
			Link string `json:"link"`
		} `json:"images"`
	} `json:"data"`
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}

// NewImgChestUploader creates a new imgchest.com uploader.
// Token is read from IMGCHEST_TOKEN environment variable.
func NewImgChestUploader() *ImgChestUploader {
	token := os.Getenv("IMGCHEST_TOKEN")
	return &ImgChestUploader{
		client: newNoProxyClient(2 * time.Minute),
		token:  token,
	}
}

// HasToken returns true if an imgchest token is configured.
func (u *ImgChestUploader) HasToken() bool {
	return u.token != ""
}

// Upload uploads an image file to imgchest.com and returns the direct CDN URL.
// Requires a valid personal access token.
//
// API: POST https://api.imgchest.com/v1/post
// Auth: Bearer <token>
// Fields: title, privacy=hidden, anonymous=true, nsfw=true, images[]=(file)
// Response: JSON with data.images[0].link containing the CDN URL.
func (u *ImgChestUploader) Upload(filePath string) (string, error) {
	if u.token == "" {
		return "", fmt.Errorf("imgchest: no token configured (set IMGCHEST_TOKEN)")
	}

	release, ok := acquireHostSem("ImgChest")
	if !ok {
		return "", fmt.Errorf("imgchest: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<uint(attempt)) * time.Second // 2s, 4s
			time.Sleep(backoff)
		}

		url, err := u.uploadOnce(filePath)
		if err == nil {
			return url, nil
		}
		lastErr = err

		if isFailFastError(err) {
			return "", err
		}
	}
	return "", fmt.Errorf("imgchest: all 3 attempts failed, last: %w", lastErr)
}

// uploadOnce performs a single upload attempt without retry logic.
func (u *ImgChestUploader) uploadOnce(filePath string) (string, error) {
	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("imgchest: stat file: %w", err)
	}

	// Build multipart preamble with form fields.
	var preamble bytes.Buffer
	mw := multipart.NewWriter(&preamble)

	if err := mw.WriteField("title", filepath.Base(filePath)); err != nil {
		return "", fmt.Errorf("imgchest: write title: %w", err)
	}
	if err := mw.WriteField("privacy", "hidden"); err != nil {
		return "", fmt.Errorf("imgchest: write privacy: %w", err)
	}
	// Note: anonymous field removed - API returns 500 with it on some accounts
	if err := mw.WriteField("nsfw", "true"); err != nil {
		return "", fmt.Errorf("imgchest: write nsfw: %w", err)
	}
	if _, err := mw.CreateFormFile("images[]", filepath.Base(filePath)); err != nil {
		return "", fmt.Errorf("imgchest: create form file: %w", err)
	}
	closing := fmt.Sprintf("\r\n--%s--\r\n", mw.Boundary())
	contentType := mw.FormDataContentType()

	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("imgchest: open file: %w", err)
	}
	defer file.Close()

	totalLen := int64(preamble.Len()) + fi.Size() + int64(len(closing))
	body := io.MultiReader(&preamble, file, bytes.NewReader([]byte(closing)))

	req, err := http.NewRequest("POST", imgChestAPIBase, body)
	if err != nil {
		return "", fmt.Errorf("imgchest: create request: %w", err)
	}
	req.ContentLength = totalLen
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Authorization", "Bearer "+u.token)
	// Without this ImgChest redirects a rejected token to /login and answers
	// with an HTML page (which surfaced as "parse response: invalid character
	// '<'" across the fleet). Asking for JSON makes it answer 401 with a real
	// reason instead, so a dead token is named as a dead token.
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", defaultUserAgent)

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("imgchest: send request: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB max response
	if err != nil {
		return "", fmt.Errorf("imgchest: read response: %w", err)
	}

	if resp.StatusCode == 429 {
		return "", fmt.Errorf("imgchest: rate limited (HTTP 429)")
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return "", imgChestAuthError(resp.StatusCode, raw)
	}

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("imgchest: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	// Belt and braces: even a 200 can be the /login page when the redirect was
	// followed, so never hand a non-JSON body to the decoder as "parse error".
	if looksLikeImgChestLoginPage(raw) {
		return "", imgChestAuthError(resp.StatusCode, raw)
	}

	var result imgChestResponse
	if err := json.Unmarshal(raw, &result); err != nil {
		return "", fmt.Errorf("imgchest: parse response: %w", err)
	}

	if !result.Success && result.Error != "" {
		return "", fmt.Errorf("imgchest: API error: %s", result.Error)
	}

	// Extract the first image URL from the response.
	if len(result.Data.Images) == 0 {
		return "", fmt.Errorf("imgchest: no images in response")
	}

	imageURL := strings.TrimSpace(result.Data.Images[0].Link)
	if imageURL == "" {
		return "", fmt.Errorf("imgchest: empty image URL in response")
	}

	// Ensure HTTPS.
	imageURL = strings.Replace(imageURL, "http://", "https://", 1)

	log.Printf("ImgChest: uploaded %s → %s", filepath.Base(filePath), imageURL)
	return imageURL, nil
}

// imgChestAuthError builds the fail-fast error for a rejected personal access
// token. The wording carries "http 401" / "unauthenticated" so
// isFailFastError stops the 3-attempt retry loop instead of re-uploading the
// same image against a credential that cannot work.
func imgChestAuthError(code int, raw []byte) error {
	body := strings.TrimSpace(string(raw))
	if looksLikeImgChestLoginPage(raw) {
		return fmt.Errorf("imgchest: token rejected (http 401 unauthenticated): host served its login page instead of the API — rotate IMGCHEST_TOKEN")
	}
	if len(body) > 200 {
		body = body[:200]
	}
	return fmt.Errorf("imgchest: token rejected (http %d unauthenticated): %s — rotate IMGCHEST_TOKEN", code, body)
}

// looksLikeImgChestLoginPage reports whether a response is ImgChest's HTML
// login/redirect page rather than the API's JSON. The redirect is followed by
// the default client, so the HTML lands with a 200 and used to be reported as
// a JSON parse failure.
func looksLikeImgChestLoginPage(raw []byte) bool {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return false
	}
	if !strings.HasPrefix(trimmed, "<") {
		return false
	}
	low := strings.ToLower(trimmed)
	return strings.Contains(low, "/login") || strings.Contains(low, "<!doctype html") || strings.Contains(low, "<html")
}

// isImgChestStorageFull reports whether the error is ImgChest's account-level
// storage quota rejection (captured live across the fleet 2026-10-20):
//
//	HTTP 403 {"error":"You've used 42.4 GB of your 10 GB storage"}
//
// The matcher is deliberately tight ("storage" together with "of your" or
// "you've used") so a plain 403 (site block, maintenance) or an auth failure
// is never mislabeled as a day-long quota hit — the isVoeStorageFull lesson:
// bare substrings like "storage" alone over-match.  Unrecoverable until an
// operator frees space, so the caller fleet-disables the host for ~24h
// instead of letting every node rediscover the quota once per session.
func isImgChestStorageFull(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "storage") &&
		(strings.Contains(msg, "of your") || strings.Contains(msg, "you've used"))
}

// VerifyImgChest checks an ImgChest personal access token without creating a
// post.  ImgChest authenticates before it validates the multipart body, so an
// empty POST is a safe probe: 401/403 means the token is dead, a 2xx or a 4xx
// validation error means it authenticated.  (A real upload round-trip would
// leave a stray post on the operator's account on every sweep, which is why
// this host probes the auth boundary rather than uploading a probe image.)
func VerifyImgChest(token string) ProbeResult {
	if strings.TrimSpace(token) == "" {
		return ProbeResult{Rejected: true, Message: "no token configured"}
	}

	req, err := http.NewRequest(http.MethodPost, imgChestAPIBase, http.NoBody)
	if err != nil {
		return ProbeResult{Message: fmt.Sprintf("create request: %v", err)}
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", defaultUserAgent)

	resp, err := probeHTTPClient.Do(req)
	if err != nil {
		return ProbeResult{Message: probeErrText(err)}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	body := strings.TrimSpace(string(raw))
	if len(body) > 200 {
		body = body[:200]
	}

	switch {
	case isImgChestStorageFull(fmt.Errorf("%s", body)):
		return ProbeResult{Quota: true, Message: "storage quota full: " + body}
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return ProbeResult{Rejected: true, Message: fmt.Sprintf("token rejected (HTTP %d): %s", resp.StatusCode, body)}
	case looksLikeImgChestLoginPage(raw):
		return ProbeResult{Rejected: true, Message: "token rejected: host served its login page instead of the API"}
	case resp.StatusCode >= 500:
		// Host-side fault: never a verdict on the credential.
		return ProbeResult{Message: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, body)}
	default:
		// 2xx (unexpected but fine) or 4xx validation ("no images") both prove
		// the bearer token was accepted.
		return ProbeResult{OK: true, Message: "token accepted"}
	}
}
