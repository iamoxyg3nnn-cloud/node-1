package uploader

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

var (
	streamtapeHTMLTagRe   = regexp.MustCompile(`<[^>]+>`)
	streamtapeHTMLNoiseRe = regexp.MustCompile(`(?is)<style[\s\S]*?</style>|<script[\s\S]*?</script>`)
)

// decodeStreamtapeJSON reads a Streamtape JSON response and produces a clear
// error when the upstream returns an HTML error/maintenance page with HTTP 200.
func decodeStreamtapeJSON(resp *http.Response, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return fmt.Errorf("empty response (HTTP %d)", resp.StatusCode)
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if trimmed[0] == '<' || strings.Contains(ct, "text/html") {
		cleaned := streamtapeHTMLNoiseRe.ReplaceAllString(string(trimmed), " ")
		cleaned = strings.Join(strings.Fields(streamtapeHTMLTagRe.ReplaceAllString(cleaned, " ")), " ")
		if len(cleaned) > 160 {
			cleaned = cleaned[:160]
		}
		if cleaned == "" {
			cleaned = "HTML error page"
		}
		return fmt.Errorf("upstream returned HTML error page (HTTP %d): %s", resp.StatusCode, cleaned)
	}
	return json.Unmarshal(trimmed, dst)
}

// streamtapeAPIBase is a var (not const) so tests can point it at a fake server.
var streamtapeAPIBase = "https://api.streamtape.com"

// buildStreamtapeCredList assembles the credential list handed to the ring
// constructor: env `STREAMTAPE_CREDS` (comma-separated `login:key` pairs) takes
// precedence, then the login/key passed by the caller — which may itself be two
// comma-separated lists (see zipStreamtapeCreds) so the central upload-key
// store can hand the fleet several accounts. This mirrors
// buildRingFromEnv so operators can hand each node its own
// pool without code changes.
func buildStreamtapeCredList(login, key string) string {
	if raw := strings.TrimSpace(os.Getenv("STREAMTAPE_CREDS")); raw != "" {
		return raw
	}
	return zipStreamtapeCreds(login, key)
}

// zipStreamtapeCreds pairs comma-separated login and key lists into `login:key`
// ring entries (l1,l2 × k1,k2 → "l1:k1,l2:k2").  A single pair degenerates to
// one entry — the pre-existing behavior.  Unmatched extras are dropped rather
// than paired with an empty half, which the ring would reject as malformed.
func zipStreamtapeCreds(login, key string) string {
	logins := splitCSVList(login)
	keys := splitCSVList(key)
	n := len(logins)
	if len(keys) < n {
		n = len(keys)
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, logins[i]+":"+keys[i])
	}
	return strings.Join(out, ",")
}

// splitCSVList splits a comma-separated list, trimming whitespace and dropping
// empty entries (shared by the streamtape zip and the key manager).
func splitCSVList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// StreamtapeUploader handles uploading files to Streamtape
type StreamtapeUploader struct {
	creds  *keyRing // "login:key" pairs; rotates on authentication failure
	client *http.Client
}

// NewStreamtapeUploader creates a new Streamtape uploader instance. The
// login/key may be overridden by a per-node pool in STREAMTAPE_CREDS, a
// comma-separated list of `login:key` pairs that are rotated through each time
// a credential is invalidated. A single
// login+key retains the existing single-credential behavior.
func NewStreamtapeUploader(login, key string) *StreamtapeUploader {
	login = strings.TrimSpace(login)
	key = strings.TrimSpace(key)
	ring := newKeyRing(buildStreamtapeCredList(login, key))
	if ring.count() == 0 && strings.Trim(login+key, " ,\t\n") != "" {
		// Keep a single (possibly half-configured) credential in the ring so a
		// typo'd login/key surfaces as a clear "authentication failed" instead
		// of an empty-key panic. A COMPLETELY empty pair must stay empty: the
		// central key store clears Streamtape by setting both to "" when the
		// operator deletes the last account, and synthesizing ":" here made the
		// host look configured, so every file still tried it and logged
		// "API error 403: Authentication failed" (captured on node-4).
		ring = newKeyRing(login + ":" + key)
	}
	ring.host = "Streamtape"
	return &StreamtapeUploader{
		creds: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute,
			Transport: &http.Transport{
				MaxIdleConns:          100,
				MaxIdleConnsPerHost:   100,
				IdleConnTimeout:       90 * time.Second,
				DisableCompression:    true,
				TLSHandshakeTimeout:   30 * time.Second,
				ResponseHeaderTimeout: 120 * time.Second,
				DialContext:           (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

type streamtapeServerResp struct {
	Status int    `json:"status"`
	Msg    string `json:"msg"`
	Result struct {
		URL string `json:"url"`
	} `json:"result"`
}

type streamtapeUploadResp struct {
	Status int    `json:"status"`
	Msg    string `json:"msg"`
	Result struct {
		ID    string `json:"id"`
		URL   string `json:"url"`
		Embed string `json:"embed"`
	} `json:"result"`
}

// Upload uploads a file to Streamtape and returns the embed/view link
func (u *StreamtapeUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Streamtape and reports progress through fn.
func (u *StreamtapeUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	release, ok := acquireHostSem("Streamtape")
	if !ok {
		return "", fmt.Errorf("streamtape: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	uploadURL, err := u.getUploadURL()
	if err != nil {
		return "", fmt.Errorf("get upload URL: %w", err)
	}

	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}

		link, err := u.uploadFile(filePath, uploadURL, progress)
		if err != nil {
			lastErr = fmt.Errorf("upload file: %w", err)
			if isUploadRateLimited(err) {
				time.Sleep(uploadBackoff(attempt, err))
				lastErr = nil
				continue
			}
			if attempt < 3 {
				continue
			}
			return "", lastErr
		}
		return link, nil
	}
	return "", lastErr
}

func (u *StreamtapeUploader) getUploadURL() (string, error) {
	if u.creds.count() == 0 {
		return "", fmt.Errorf("Streamtape credentials not configured")
	}

	var lastErr error
	for k := 0; k < u.creds.count(); k++ {
		login, key, ok := splitStreamtapeCred(u.creds.current())
		if !ok {
			lastErr = fmt.Errorf("invalid streamtape credential (want login:key)")
			u.creds.rotateReason("invalid credential format")
			continue
		}

		url := fmt.Sprintf("%s/file/ul?login=%s&key=%s", streamtapeAPIBase, login, key)
		req, err := http.NewRequest("GET", url, nil)
		if err != nil {
			return "", fmt.Errorf("create request: %w", err)
		}
		req.Header.Set("User-Agent", defaultUserAgent)

		resp, err := u.client.Do(req)
		if err != nil {
			return "", fmt.Errorf("request: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			return "", fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}

		var serverResp streamtapeServerResp
		decodeErr := decodeStreamtapeJSON(resp, &serverResp)
		resp.Body.Close()
		if decodeErr != nil {
			return "", fmt.Errorf("decode response: %w", decodeErr)
		}
		if serverResp.Status != 200 {
			err = fmt.Errorf("API error %d: %s", serverResp.Status, serverResp.Msg)
			// A full folder is an account-level capacity limit. Rotate to the
			// next configured account if we have one; otherwise surface it so
			// the caller disables the host fleet-wide instead of retrying every
			// remaining file against the same full folder.
			if isStreamtapeFolderFull(err) {
				if u.creds.count() > 1 {
					u.creds.rotateReason("folder full")
					lastErr = err
					continue
				}
				return "", err
			}
			// A rejected credential — rotate to the next pair in the pool.
			if isUploadAuthError(err) {
				if u.creds.count() > 1 {
					u.creds.rotateReason("authentication failed")
					lastErr = err
					continue
				}
				// Single credential is auth-rejected - mark host as dead for this run
				// by returning the error so caller can handle it
				return "", err
			}
			return "", err
		}
		if serverResp.Result.URL == "" {
			return "", fmt.Errorf("empty upload URL in response")
		}
		return serverResp.Result.URL, nil
	}
	return "", lastErr
}

// splitStreamtapeCred splits a ring entry of the form `login:key` into its two
// parts.  The login/key pair is joined by the first `:` so a key containing a
// colon is preserved.
func splitStreamtapeCred(cred string) (login, key string, ok bool) {
	idx := strings.IndexByte(cred, ':')
	if idx < 0 {
		return "", "", false
	}
	return cred[:idx], cred[idx+1:], true
}

// isStreamtapeFolderFull reports whether Streamtape rejected the request
// because the destination folder (the account's storage) is full. Live wording
// is "This folder is full of videos, cannot continue"; the other needles keep
// the match robust to small wording changes. This is an account-level capacity
// limit, not a dead credential, so the caller rotates to another account when
// one is configured.
func isStreamtapeFolderFull(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "folder is full") ||
		strings.Contains(msg, "folder full") ||
		strings.Contains(msg, "full of videos")
}

func (u *StreamtapeUploader) uploadFile(filePath, uploadURL string, progress ProgressFunc) (string, error) {
	// Build multipart body with exact Content-Length — Streamtape rejects chunked encoding.
	body, contentLen, contentType, closer, err := multipartStreamWithProgress(nil, "file", filePath, "Streamtape", progress)
	if err != nil {
		return "", fmt.Errorf("build multipart: %w", err)
	}
	defer closer.Close()

	req, err := http.NewRequest("POST", uploadURL, body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.ContentLength = contentLen
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("User-Agent", defaultUserAgent)

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("upload status 429: rate limit — %s", strings.TrimSpace(string(body)))
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("upload status %d: %s", resp.StatusCode, string(body))
	}

	var uploadResp streamtapeUploadResp
	if err := decodeStreamtapeJSON(resp, &uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}
	if uploadResp.Status != 200 {
		return "", fmt.Errorf("upload API error %d: %s", uploadResp.Status, uploadResp.Msg)
	}
	if uploadResp.Result.ID == "" {
		return "", fmt.Errorf("empty file ID in upload response")
	}

	embedURL := uploadResp.Result.Embed
	if embedURL == "" {
		embedURL = fmt.Sprintf("https://streamtape.com/e/%s/", uploadResp.Result.ID)
	}
	return embedURL, nil
}
