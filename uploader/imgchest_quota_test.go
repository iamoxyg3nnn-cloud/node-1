package uploader

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// imgChestQuotaBody403 is the exact live rejection ImgChest returns once the
// shared account's storage quota is blown (captured across the fleet
// 2026-10-20: "You've used 42.4 GB of your 10 GB storage" on 3+ nodes).
const imgChestQuotaBody403 = `{"error":"You've used 42.4 GB of your 10 GB storage"}`

// TestImgChestStorageFullClassifier pins the H3 matcher against the live body
// and the look-alikes it must NOT classify (a plain 403 or an auth failure
// must never cost the host a day-long fleet disable).
func TestImgChestStorageFullClassifier(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"live quota body", fmt.Errorf("imgchest: HTTP 403: %s", imgChestQuotaBody403), true},
		{"quota via API-error path", fmt.Errorf("imgchest: API error: You've used 42.4 GB of your 10 GB storage"), true},
		{"plain 403", fmt.Errorf("imgchest: HTTP 403: Forbidden"), false},
		{"auth failure", fmt.Errorf("imgchest: HTTP 401: unauthorized"), false},
		{"rate limit wording", fmt.Errorf("imgchest: HTTP 429: rate limit reached"), false},
		{"generic storage word alone", fmt.Errorf("imgchest: HTTP 500: storage backend unavailable"), false},
		{"nil", nil, false},
	}
	for _, tc := range cases {
		if got := isImgChestStorageFull(tc.err); got != tc.want {
			t.Errorf("%s: isImgChestStorageFull(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// newImgChestQuotaServer returns a fake ImgChest that answers every request
// with the given status/body and counts requests.
func newImgChestQuotaServer(t *testing.T, status int, body string) (*httptest.Server, *int64) {
	t.Helper()
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

// newImgChestTestUploader points imgChestAPIBase at the fake and builds a
// MultiImageUploader whose only configured host is ImgChest.
func newImgChestTestUploader(t *testing.T, srv *httptest.Server) *MultiImageUploader {
	t.Helper()
	oldBase := imgChestAPIBase
	imgChestAPIBase = srv.URL
	t.Cleanup(func() { imgChestAPIBase = oldBase })
	return &MultiImageUploader{
		imgchest: &ImgChestUploader{client: srv.Client(), token: "test-token"},
	}
}

// TestImgChestStorageFullDisablesHostFleetWide is the H3 regression guard: the
// first quota rejection must (1) fail fast after a single request and (2)
// publish a ~24h disable locally (timed + fleet cache), after which further
// calls skip the host WITHOUT touching the server — the pre-fix behavior was
// that all 18 nodes re-discovered the dead quota once per session.
func TestImgChestStorageFullDisablesHostFleetWide(t *testing.T) {
	defer clearTimedDisablesForTest()

	srv, hits := newImgChestQuotaServer(t, http.StatusForbidden, imgChestQuotaBody403)
	m := newImgChestTestUploader(t, srv)

	_, err := m.tryImgChest(imgbbTempImage(t))
	if err == nil {
		t.Fatal("expected the quota rejection to surface as an error")
	}
	if !isImgChestStorageFull(err) {
		t.Errorf("error should classify as storage-full, got: %v", err)
	}
	if got := atomic.LoadInt64(hits); got != 1 {
		t.Errorf("quota 403 is fail-fast — server saw %d requests, want 1", got)
	}

	if !isHostTimedOut("ImgChest") {
		t.Fatal("ImgChest must be timed-disabled after a storage-quota rejection")
	}
	if remaining := time.Until(hostTimedOutUntil("ImgChest")); remaining < 23*time.Hour {
		t.Errorf("timed disable should be ~24h, got %s", remaining)
	}
	if !isFleetHostBackedOff("ImgChest") {
		t.Fatal("the disable must also enter the fleet-wide backoff cache so peers skip the host")
	}

	// Second call: skipped without a request and with a clear message.
	_, err = m.tryImgChest(imgbbTempImage(t))
	if err == nil || !strings.Contains(err.Error(), "skipped") {
		t.Errorf("second call should be skipped with a clear error, got: %v", err)
	}
	if got := atomic.LoadInt64(hits); got != 1 {
		t.Errorf("a backed-off ImgChest must not be contacted — server saw %d requests, want 1", got)
	}
}

// TestImgChestPlain403DoesNotDisableHost is the over-match guard: a 403 that
// is NOT the storage quota (site block / maintenance) must fail the attempt
// but must NOT disable the host for the fleet for a day.
func TestImgChestPlain403DoesNotDisableHost(t *testing.T) {
	defer clearTimedDisablesForTest()

	srv, _ := newImgChestQuotaServer(t, http.StatusForbidden, `{"error":"Forbidden"}`)
	m := newImgChestTestUploader(t, srv)

	_, err := m.tryImgChest(imgbbTempImage(t))
	if err == nil {
		t.Fatal("expected the 403 to surface as an error")
	}
	if isImgChestStorageFull(err) {
		t.Errorf("a plain 403 must not classify as storage-full, got: %v", err)
	}
	if isHostTimedOut("ImgChest") || isFleetHostBackedOff("ImgChest") {
		t.Error("a plain 403 must not disable ImgChest fleet-wide")
	}
}

// TestImgChestUnconfiguredTokenIsNotAnHTTPCall: no token → the preset error,
// zero requests, no disable.
func TestImgChestUnconfiguredTokenIsNotAnHTTPCall(t *testing.T) {
	defer clearTimedDisablesForTest()

	srv, hits := newImgChestQuotaServer(t, http.StatusForbidden, imgChestQuotaBody403)
	m := newImgChestTestUploader(t, srv)
	m.imgchest.token = ""

	_, err := m.tryImgChest(imgbbTempImage(t))
	if err == nil || !strings.Contains(err.Error(), "IMGCHEST_TOKEN not set") {
		t.Errorf("want the not-configured error, got: %v", err)
	}
	if got := atomic.LoadInt64(hits); got != 0 {
		t.Errorf("server saw %d requests with no token configured, want 0", got)
	}
	if isHostTimedOut("ImgChest") {
		t.Error("a missing token must not disable the host")
	}
}

// TestImgChestTokenRejectionIsFailFast covers the live fleet failure of
// 2026-12-07: a dead ImgChest token makes the host redirect to /login, so the
// client received an HTML page and reported "parse response: invalid character
// '<'" three times per image instead of naming the cause.
func TestImgChestTokenRejectionIsFailFast(t *testing.T) {
	var hits int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		if r.Header.Get("Accept") != "application/json" {
			// Legacy behaviour: redirect to the login page (HTML body, 302→/login→200).
			http.Redirect(w, r, "/login", http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"message":"Unauthenticated."}`))
	}))
	defer ts.Close()

	oldBase := imgChestAPIBase
	imgChestAPIBase = ts.URL
	defer func() { imgChestAPIBase = oldBase }()

	dir := t.TempDir()
	file := filepath.Join(dir, "probe.jpg")
	if err := os.WriteFile(file, []byte("jpegbytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	u := NewImgChestUploader()
	u.token = "dead-token"
	u.client = ts.Client()

	_, err := u.Upload(file)
	if err == nil {
		t.Fatal("expected the rejected token to fail the upload")
	}
	msg := err.Error()
	if !strings.Contains(msg, "token rejected") {
		t.Fatalf("error should name the rejected token, got: %v", err)
	}
	if strings.Contains(msg, "parse response") {
		t.Fatalf("a login page must not be reported as a JSON parse failure: %v", err)
	}
	if !isFailFastError(err) {
		t.Fatalf("a dead token must be fail-fast (no 3× retry per image): %v", err)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("host hit %d times, want exactly 1 attempt", got)
	}
}

// TestVerifyImgChest pins the probe verdicts: only an auth rejection is
// "dead"; a validation error proves the token was accepted, and a 5xx is a
// host fault that must never condemn a credential.
func TestVerifyImgChest(t *testing.T) {
	cases := []struct {
		name     string
		status   int
		body     string
		ok       bool
		rejected bool
		quota    bool
	}{
		{"live unauth", http.StatusUnauthorized, `{"message":"Unauthenticated."}`, false, true, false},
		{"forbidden", http.StatusForbidden, `{"message":"Forbidden"}`, false, true, false},
		{"login page html", http.StatusOK, `<!DOCTYPE html><html><head><meta http-equiv="refresh" content="0;url='/login'"></head></html>`, false, true, false},
		{"validation error means auth ok", http.StatusUnprocessableEntity, `{"message":"The images field is required."}`, true, false, false},
		{"quota", http.StatusForbidden, imgChestQuotaBody403, false, false, true},
		{"host fault", http.StatusBadGateway, `bad gateway`, false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get("Bearer") + r.Header.Get("Authorization"); !strings.Contains(got, "Bearer tok") {
					t.Errorf("probe did not send the bearer token, auth header = %q", got)
				}
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer ts.Close()

			oldBase := imgChestAPIBase
			imgChestAPIBase = ts.URL
			defer func() { imgChestAPIBase = oldBase }()

			res := VerifyImgChest("tok")
			if res.OK != tc.ok || res.Rejected != tc.rejected || res.Quota != tc.quota {
				t.Fatalf("VerifyImgChest = %+v, want ok=%v rejected=%v quota=%v", res, tc.ok, tc.rejected, tc.quota)
			}
		})
	}
}
