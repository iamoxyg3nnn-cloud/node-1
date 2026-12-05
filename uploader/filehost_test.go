package uploader

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestFileHostCodeExtraction(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"abc1234", "abc1234"},
		{"https://filehost.net/abc1234", "abc1234"},
		{"https://filehost.net/v/abc1234", "abc1234"},
		{"https://filehost.net/e/abc1234", "abc1234"},
		{"https://filehost.net/abc1234?autoplay=1", "abc1234"},
		{"", ""},
		{"abc", ""}, // too short
	}

	for _, cse := range cases {
		if got := fileHostCode(cse.in); got != cse.want {
			t.Errorf("fileHostCode(%q) = %q, want %q", cse.in, got, cse.want)
		}
	}
}

func TestFileHostUploadSuccess(t *testing.T) {
	var uploadServerCalled bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/upload/server":
			if r.URL.Query().Get("key") != "test-key" {
				w.WriteHeader(http.StatusUnauthorized)
				json.NewEncoder(w).Encode(map[string]any{"status": 401, "msg": "Invalid API key"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"status": 200,
				"msg":    "OK",
				"result": "http://" + r.Host + "/upload/target?key=test-key",
			})
		case "/upload/target":
			uploadServerCalled = true
			if err := r.ParseMultipartForm(10 << 20); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			file, _, err := r.FormFile("file")
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				json.NewEncoder(w).Encode(map[string]any{"status": 400, "msg": "No file uploaded"})
				return
			}
			file.Close()

			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"status": 200,
				"msg":    "OK",
				"result": []map[string]any{
					{
						"filecode":     "abc1234",
						"download_url": "https://filehost.net/abc1234",
						"status":       200,
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldBase := fileHostAPIBase
	fileHostAPIBase = ts.URL
	defer func() { fileHostAPIBase = oldBase }()

	tmpDir := t.TempDir()
	dummyVideo := filepath.Join(tmpDir, "test.mp4")
	if err := os.WriteFile(dummyVideo, []byte("fake video content"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFileHostUploader("test-key")
	u.client = ts.Client()

	link, err := u.Upload(dummyVideo)
	if err != nil {
		t.Fatalf("unexpected upload error: %v", err)
	}
	if !uploadServerCalled {
		t.Error("upload server endpoint was not called")
	}
	want := fileHostViewBase + "/v/abc1234"
	if link != want {
		t.Errorf("got link %q, want %q", link, want)
	}
}

func TestFileHostLargeFileUsesChunkedUpload(t *testing.T) {
	var mu sync.Mutex
	uploadedParts := map[string]int64{}
	var completeCalled bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/upload/server":
			t.Errorf("single-POST /upload/server must not be called for >64MB file")
			http.Error(w, "unexpected single upload", http.StatusBadRequest)
		case "/uploads/chunked":
			if r.Header.Get("X-API-Key") != "test-key" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			// Simulate resumed session where chunks 0..11 were already received and 12..13 remain.
			json.NewEncoder(w).Encode(map[string]any{
				"status":         "ok",
				"upload_id":      "up_test_105mb",
				"kind":           "video",
				"chunk_bytes":    8 * 1024 * 1024,
				"chunk_count":    14,
				"received_bytes": 12 * 8 * 1024 * 1024,
				"missing":        []int{12, 13},
				"resumed":        true,
				"chunk_url":      "http://" + r.Host + "/up/up_test_105mb/",
				"chunk_token":    "tok_abc",
			})
		case "/up/up_test_105mb/12", "/up/up_test_105mb/13":
			if r.Header.Get("X-Upload-Token") != "tok_abc" {
				http.Error(w, "missing upload token", http.StatusUnauthorized)
				return
			}
			n, err := io.Copy(io.Discard, r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			uploadedParts[filepath.Base(r.URL.Path)] = n
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		case "/uploads/chunked/up_test_105mb/complete":
			completeCalled = true
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(map[string]any{
				"status": "ok",
				"kind":   "video",
				"code":   "vid105mbok",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldBase := fileHostAPIBase
	fileHostAPIBase = ts.URL
	defer func() { fileHostAPIBase = oldBase }()

	tmpDir := t.TempDir()
	dummyVideo := filepath.Join(tmpDir, "huge.mp4")
	f, err := os.Create(dummyVideo)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(105 * 1024 * 1024); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()

	u := NewFileHostUploader("test-key")
	u.client = ts.Client()

	link, err := u.Upload(dummyVideo)
	if err != nil {
		t.Fatalf("expected large chunked upload to succeed, got error: %v", err)
	}
	want := fileHostViewBase + "/v/vid105mbok"
	if link != want {
		t.Errorf("got link %q, want %q", link, want)
	}
	if !completeCalled {
		t.Error("expected /complete to be called")
	}
	if uploadedParts["12"] != 8*1024*1024 || uploadedParts["13"] != 1*1024*1024 {
		t.Errorf("unexpected uploaded chunk sizes: %+v", uploadedParts)
	}
}

func TestFileHostChunked413FallbackAnd409Retry(t *testing.T) {
	const rawData = "0123456789ABCDEF"
	var mu sync.Mutex
	chunks := map[string][]byte{}
	completeCalls := 0

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/upload/server":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"status": 200,
				"msg":    "OK",
				"result": "http://" + r.Host + "/upload/target",
			})
		case "/upload/target":
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			w.Write([]byte("<html><title>413 Request Entity Too Large</title></html>"))
		case "/uploads/chunked":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(map[string]any{
				"status":      "ok",
				"upload_id":   "up_fallback",
				"chunk_bytes": 6,
				"missing":     []int{0, 1, 2},
			})
		case "/uploads/chunked/up_fallback/0", "/uploads/chunked/up_fallback/1", "/uploads/chunked/up_fallback/2":
			if r.Header.Get("X-API-Key") != "test-key" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			chunks[filepath.Base(r.URL.Path)] = b
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		case "/uploads/chunked/up_fallback/complete":
			completeCalls++
			w.Header().Set("Content-Type", "application/json")
			if completeCalls == 1 {
				w.WriteHeader(http.StatusConflict)
				json.NewEncoder(w).Encode(map[string]any{
					"status":  "fail",
					"missing": []int{2},
				})
				return
			}
			json.NewEncoder(w).Encode(map[string]any{
				"status": "ok",
				"video": map[string]any{
					"public_id": "fbok1234",
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldBase := fileHostAPIBase
	fileHostAPIBase = ts.URL
	defer func() { fileHostAPIBase = oldBase }()

	tmpDir := t.TempDir()
	dummyVideo := filepath.Join(tmpDir, "fallback.mp4")
	if err := os.WriteFile(dummyVideo, []byte(rawData), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFileHostUploader("test-key")
	u.client = ts.Client()

	link, err := u.Upload(dummyVideo)
	if err != nil {
		t.Fatalf("expected 413 fallback to chunked upload to succeed, got: %v", err)
	}
	if link != fileHostViewBase+"/v/fbok1234" {
		t.Errorf("got link %q, want %q", link, fileHostViewBase+"/v/fbok1234")
	}
	if completeCalls != 2 {
		t.Errorf("expected 2 /complete calls (409 retry then 200), got %d", completeCalls)
	}
	assembled := bytes.Join([][]byte{chunks["0"], chunks["1"], chunks["2"]}, nil)
	if string(assembled) != rawData {
		t.Errorf("assembled bytes = %q, want %q", string(assembled), rawData)
	}
}

func TestFileHostErrorClassifiers(t *testing.T) {
	procErr := errors.New("start chunked upload failed with status 403: too many videos processing right now")
	if !isFileHostProcessingError(procErr) {
		t.Error("expected processing error to match isFileHostProcessingError")
	}
	if isFileHostAuthError(procErr) {
		t.Error("processing 403 must not be classified as dead-key auth error")
	}

	sizeErr := errors.New("upload failed with status 413: file exceeds Cloudflare 100MB limit")
	if isFileHostQuotaError(sizeErr) {
		t.Error("413 size limit must not be classified as account storage quota error")
	}
}

func TestFileHostNonRetryable413(t *testing.T) {
	var targetCalls int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/upload/server":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"status": 200,
				"msg":    "OK",
				"result": "http://" + r.Host + "/upload/target",
			})
		case "/upload/target":
			targetCalls++
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			w.Write([]byte("<html><title>413 Request Entity Too Large</title></html>"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldBase := fileHostAPIBase
	fileHostAPIBase = ts.URL
	defer func() { fileHostAPIBase = oldBase }()

	tmpDir := t.TempDir()
	dummyVideo := filepath.Join(tmpDir, "test.mp4")
	os.WriteFile(dummyVideo, []byte("fake video"), 0o644)

	u := NewFileHostUploader("test-key")
	u.client = ts.Client()

	_, err := u.Upload(dummyVideo)
	if err == nil {
		t.Fatal("expected 413 error, got nil")
	}
	if targetCalls != 1 {
		t.Errorf("expected exactly 1 call before failing fast on 413, got %d calls", targetCalls)
	}
}
