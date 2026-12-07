package uploader

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestFileDitchUploadSuccess(t *testing.T) {
	const rawData = "hello-fileditch-raw-put-bytes!"
	var mu sync.Mutex
	var gotBody []byte
	var gotQuery string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/upload.php" {
			http.NotFound(w, r)
			return
		}
		if r.Method != "PUT" && r.Method != "POST" {
			http.Error(w, "expected PUT", http.StatusMethodNotAllowed)
			return
		}
		b, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotBody = b
		gotQuery = r.URL.RawQuery
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"success":  true,
			"url":      "https://fileditchvids.st/alpha27/a3f9c1b2d4e5f6071829/sample.mp4",
			"filename": "sample.mp4",
			"size":     len(rawData),
		})
	}))
	defer ts.Close()

	oldBase := fileDitchUploadBase
	fileDitchUploadBase = ts.URL + "/upload.php"
	defer func() { fileDitchUploadBase = oldBase }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "sample.mp4")
	if err := os.WriteFile(videoPath, []byte(rawData), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFileDitchUploader()
	u.client = ts.Client()

	var progressCalled bool
	link, err := u.UploadWithProgress(videoPath, func(host string, current, total int64) {
		if host == "FileDitch" && total == int64(len(rawData)) {
			progressCalled = true
		}
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if link != "https://fileditchvids.st/alpha27/a3f9c1b2d4e5f6071829/sample.mp4" {
		t.Errorf("got link %q", link)
	}
	if !progressCalled {
		t.Error("expected progress callback for FileDitch")
	}
	mu.Lock()
	defer mu.Unlock()
	if string(gotBody) != rawData {
		t.Errorf("uploaded body = %q, want %q", string(gotBody), rawData)
	}
	if !strings.Contains(gotQuery, "filename=sample.mp4") {
		t.Errorf("expected filename query param, got %q", gotQuery)
	}
}

func TestFileDitchRetryOn503(t *testing.T) {
	var mu sync.Mutex
	var putCalls int

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		putCalls++
		call := putCalls
		mu.Unlock()
		if call == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(`{"error":"temporarily overloaded"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"url":     "https://fileditchvids.st/alpha27/ok123/retry.mp4",
			"size":    11,
		})
	}))
	defer ts.Close()

	oldBase := fileDitchUploadBase
	fileDitchUploadBase = ts.URL + "/upload.php"
	defer func() { fileDitchUploadBase = oldBase }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "retry.mp4")
	if err := os.WriteFile(videoPath, []byte("retry-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFileDitchUploader()
	u.client = ts.Client()

	link, err := u.Upload(videoPath)
	if err != nil {
		t.Fatalf("expected retry to succeed, got: %v", err)
	}
	if link != "https://fileditchvids.st/alpha27/ok123/retry.mp4" {
		t.Errorf("got link %q", link)
	}
	mu.Lock()
	defer mu.Unlock()
	if putCalls != 2 {
		t.Errorf("expected 2 PUT attempts, got %d", putCalls)
	}
}

func TestFileDitchUploadsClosed403FailsFast(t *testing.T) {
	var mu sync.Mutex
	var putCalls int

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		putCalls++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"uploads are closed"}`))
	}))
	defer ts.Close()

	oldBase := fileDitchUploadBase
	fileDitchUploadBase = ts.URL + "/upload.php"
	defer func() { fileDitchUploadBase = oldBase }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "closed.mp4")
	if err := os.WriteFile(videoPath, []byte("never-sent"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFileDitchUploader()
	u.client = ts.Client()

	_, err := u.Upload(videoPath)
	if err == nil {
		t.Fatal("expected an error for closed uploads")
	}
	if !strings.Contains(err.Error(), "uploads closed") {
		t.Errorf("expected clear closed-uploads error, got: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if putCalls != 1 {
		t.Errorf("closed uploads must not be retried, got %d attempts", putCalls)
	}
}

func TestFileDitchOversizeRejected(t *testing.T) {
	oldMax := fileDitchMaxSize
	fileDitchMaxSize = 8
	defer func() { fileDitchMaxSize = oldMax }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "big.mp4")
	if err := os.WriteFile(videoPath, []byte("123456789"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFileDitchUploader()
	if _, err := u.Upload(videoPath); err == nil || !strings.Contains(err.Error(), "per-file cap") {
		t.Errorf("expected per-file cap error, got: %v", err)
	}
}
