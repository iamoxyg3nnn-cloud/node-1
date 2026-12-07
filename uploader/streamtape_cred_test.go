package uploader

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestZipStreamtapeCreds(t *testing.T) {
	cases := []struct {
		login, key string
		want       string
	}{
		{"l1", "k1", "l1:k1"},
		{"l1,l2", "k1,k2", "l1:k1,l2:k2"},
		{"l1, l2", " k1 , k2 ", "l1:k1,l2:k2"},
		{"l1,l2", "k1", "l1:k1"},            // unmatched extra login dropped
		{"l1", "k1,k2", "l1:k1"},            // unmatched extra key dropped
		{"", "", ""},                        // nothing configured
		{"l1", "", ""},                      // half a pair is not a credential
		{" , ", " , ", ""},                  // whitespace-only entries dropped
		{"l1, ,l2", "k1,k2", "l1:k1,l2:k2"}, // empty middle entry dropped
	}
	for _, tc := range cases {
		got := zipStreamtapeCreds(tc.login, tc.key)
		if got != tc.want {
			t.Errorf("zipStreamtapeCreds(%q, %q) = %q, want %q", tc.login, tc.key, got, tc.want)
		}
	}
}

func TestBuildStreamtapeCredListPrefersEnvPool(t *testing.T) {
	t.Setenv("STREAMTAPE_CREDS", "e1:p1,e2:p2")
	if got := buildStreamtapeCredList("l1", "k1"); got != "e1:p1,e2:p2" {
		t.Fatalf("env pool should win, got %q", got)
	}

	t.Setenv("STREAMTAPE_CREDS", "")
	if got := buildStreamtapeCredList("l1,l2", "k1,k2"); got != "l1:k1,l2:k2" {
		t.Fatalf("zipped caller creds, got %q", got)
	}
	if got := buildStreamtapeCredList("l1", "k1"); got != "l1:k1" {
		t.Fatalf("single pair, got %q", got)
	}
}

// TestNewStreamtapeUploaderAcceptsPairedLists verifies the constructor accepts
// comma-separated login/key lists from the central store and zips them into a
// rotating ring of accounts.
func TestNewStreamtapeUploaderAcceptsPairedLists(t *testing.T) {
	t.Setenv("STREAMTAPE_CREDS", "")
	u := NewStreamtapeUploader("l1,l2", "k1,k2")
	if u.creds.count() != 2 {
		t.Fatalf("count = %d, want 2", u.creds.count())
	}
	if l, k, ok := splitStreamtapeCred(u.creds.current()); !ok || l != "l1" || k != "k1" {
		t.Fatalf("current = (%q,%q,%v), want l1/k1/true", l, k, ok)
	}
	u.creds.rotate()
	if l, k, ok := splitStreamtapeCred(u.creds.current()); !ok || l != "l2" || k != "k2" {
		t.Fatalf("after rotate = (%q,%q,%v), want l2/k2/true", l, k, ok)
	}
}

func TestStreamtapeHTMLErrorPage200(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`<!DOCTYPE html><html><head><title>oopps</title><style>body{background:#ffc054}</style></head><body>Ooops.. an error occured on our side.</body></html>`))
	}))
	defer ts.Close()

	oldBase := streamtapeAPIBase
	streamtapeAPIBase = ts.URL
	defer func() { streamtapeAPIBase = oldBase }()

	t.Setenv("STREAMTAPE_CREDS", "")
	u := NewStreamtapeUploader("l1", "k1")
	u.client = ts.Client()

	_, err := u.getUploadURL()
	if err == nil {
		t.Fatal("expected error on HTML 200 response")
	}
	if !strings.Contains(err.Error(), "upstream returned HTML error page") {
		t.Fatalf("unexpected error: %v", err)
	}
	if isUploadAuthError(err) {
		t.Fatalf("HTML outage page must not be classified as auth error: %v", err)
	}
}

// TestStreamtapeFolderFullRotatesToNextAccount covers the live rejection
// `get upload URL: API error 400: This folder is full of videos, cannot
// continue`: a full folder is account-level capacity, so a multi-account ring
// must rotate instead of failing the whole host on the first account.
func TestStreamtapeFolderFullRotatesToNextAccount(t *testing.T) {
	var logins []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		login := r.URL.Query().Get("login")
		logins = append(logins, login)
		w.Header().Set("Content-Type", "application/json")
		if login == "l1" {
			json.NewEncoder(w).Encode(map[string]any{
				"status": 400,
				"msg":    "This folder is full of videos, cannot continue",
			})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"status": 200,
			"result": map[string]any{"url": "https://upload.example/" + login},
		})
	}))
	defer ts.Close()

	oldBase := streamtapeAPIBase
	streamtapeAPIBase = ts.URL
	defer func() { streamtapeAPIBase = oldBase }()

	t.Setenv("STREAMTAPE_CREDS", "")
	u := NewStreamtapeUploader("l1,l2", "k1,k2")
	u.client = ts.Client()

	got, err := u.getUploadURL()
	if err != nil {
		t.Fatalf("expected rotation past the full account, got error: %v", err)
	}
	if got != "https://upload.example/l2" {
		t.Fatalf("upload URL = %q, want the second account", got)
	}
	if len(logins) != 2 || logins[0] != "l1" || logins[1] != "l2" {
		t.Fatalf("logins tried = %v, want [l1 l2]", logins)
	}
}

// TestStreamtapeFolderFullSingleAccountIsAccountDisabled ensures the error
// wording reaches the account-level classifier so the caller disables the host
// fleet-wide instead of retrying every remaining file against the full folder.
func TestStreamtapeFolderFullSingleAccountIsAccountDisabled(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"status": 400,
			"msg":    "This folder is full of videos, cannot continue",
		})
	}))
	defer ts.Close()

	oldBase := streamtapeAPIBase
	streamtapeAPIBase = ts.URL
	defer func() { streamtapeAPIBase = oldBase }()

	t.Setenv("STREAMTAPE_CREDS", "")
	u := NewStreamtapeUploader("l1", "k1")
	u.client = ts.Client()

	_, err := u.getUploadURL()
	if err == nil {
		t.Fatal("expected error from a full-folder account")
	}
	if !isStreamtapeFolderFull(err) {
		t.Fatalf("error not recognised as folder full: %v", err)
	}
	if !isAccountDisabledError(err) {
		t.Fatalf("folder full must disable the account fleet-wide: %v", err)
	}
}

// TestNewStreamtapeUploaderEmptyPairStaysEmpty pins the regression behind the
// fleet's "API error 403: Authentication failed" noise: when the central key
// store clears Streamtape (operator deleted the last account), the constructor
// used to synthesize a ":" credential, so the host still looked configured and
// every file burned an attempt against an empty login/key.
func TestNewStreamtapeUploaderEmptyPairStaysEmpty(t *testing.T) {
	t.Setenv("STREAMTAPE_CREDS", "")
	for _, pair := range [][2]string{{"", ""}, {"   ", "\t"}, {",", ","}} {
		u := NewStreamtapeUploader(pair[0], pair[1])
		if got := u.creds.count(); got != 0 {
			t.Fatalf("NewStreamtapeUploader(%q,%q) ring count = %d, want 0 (host must not be registered)", pair[0], pair[1], got)
		}
	}
}

// TestNewStreamtapeUploaderHalfPairStillReported keeps the original intent of
// the fallback: a half-configured pair must still reach the API so the operator
// sees an authentication failure instead of silence.
func TestNewStreamtapeUploaderHalfPairStillReported(t *testing.T) {
	t.Setenv("STREAMTAPE_CREDS", "")
	u := NewStreamtapeUploader("l1", "")
	if got := u.creds.count(); got != 1 {
		t.Fatalf("half pair ring count = %d, want 1", got)
	}
}
