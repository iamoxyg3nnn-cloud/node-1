package uploader

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

const streamainTestPage = `<!doctype html><html><head><meta name="csrf-token" content="test-csrf-token-123"/></head><body>upload</body></html>`

// startStreamainTestServer spins up a fake Streamain: landing page with a CSRF
// meta tag and a /upload endpoint that accepts Dropzone-style chunk posts.
func startStreamainTestServer(t *testing.T, chunkResponses func(index, total int) (int, string)) (*httptest.Server, *sync.Mutex, *[]streamainChunk) {
	t.Helper()
	var mu sync.Mutex
	chunks := &[]streamainChunk{}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == streamainPagePath:
			if r.Method != "GET" {
				http.Error(w, "expected GET", http.StatusMethodNotAllowed)
				return
			}
			w.Write([]byte(streamainTestPage))
		case r.URL.Path == "/upload":
			if r.Method != "POST" {
				http.Error(w, "expected POST", http.StatusMethodNotAllowed)
				return
			}
			if r.Header.Get("X-CSRF-TOKEN") != "test-csrf-token-123" {
				http.Error(w, "missing csrf", http.StatusForbidden)
				return
			}
			if err := r.ParseMultipartForm(int64(streamainChunkSize) * 2); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			ch := streamainChunk{
				Index:        r.FormValue("dzchunkindex"),
				Offset:       r.FormValue("dzchunkbyteoffset"),
				TotalSize:    r.FormValue("dztotalfilesize"),
				TotalChunks:  r.FormValue("dztotalchunkcount"),
				Size:         r.FormValue("size"),
				Type:         r.FormValue("type"),
				AutoDelete:   r.FormValue("upload_auto_delete"),
				Body:         nil,
				ContentBytes: 0,
			}
			file, _, err := r.FormFile("file")
			if err != nil {
				http.Error(w, "missing file part", http.StatusBadRequest)
				return
			}
			defer file.Close()
			b, _ := io.ReadAll(file)
			ch.Body = b
			ch.ContentBytes = int64(len(b))
			mu.Lock()
			*chunks = append(*chunks, ch)
			idx := len(*chunks)
			mu.Unlock()
			status, payload := chunkResponses(idx-1, -1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			w.Write([]byte(payload))
		default:
			http.NotFound(w, r)
		}
	}))
	return ts, &mu, chunks
}

type streamainChunk struct {
	Index, Offset, TotalSize, TotalChunks, Size, Type, AutoDelete string
	Body                                                          []byte
	ContentBytes                                                  int64
}

func TestStreamainChunkedUploadSuccess(t *testing.T) {
	raw := []byte(strings.Repeat("streamain-video-bytes-", 300)) // 6600 bytes -> 2 chunks at 4096
	// Shrink the chunk size for the test so the file spans two chunks.
	oldChunk := streamainChunkSize
	streamainChunkSize = 4096
	defer func() { streamainChunkSize = oldChunk }()

	ts, mu, chunks := startStreamainTestServer(t, func(index, _ int) (int, string) {
		if index == 0 {
			return http.StatusOK, `{"type":"ok"}`
		}
		return http.StatusOK, `{"type":"success","file_id":"AbC123","file_link":"https://streamain.com/en/AbC123/watch"}`
	})
	defer ts.Close()

	oldBase := streamainBaseURL
	oldUpload := streamainUploadURL
	streamainBaseURL = ts.URL
	streamainUploadURL = ts.URL + "/upload"
	defer func() {
		streamainBaseURL = oldBase
		streamainUploadURL = oldUpload
	}()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "sample.mp4")
	if err := os.WriteFile(videoPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewStreamainUploader()
	u.client = ts.Client()

	var progressCalls int
	link, err := u.UploadWithProgress(videoPath, func(host string, current, total int64) {
		if host == "Streamain" && total == int64(len(raw)) && current < total {
			progressCalls++
		}
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if link != "https://streamain.com/en/AbC123/watch" {
		t.Errorf("got link %q", link)
	}
	if progressCalls == 0 {
		t.Error("expected progress callbacks for Streamain")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(*chunks) != 2 {
		t.Fatalf("expected 2 chunks, got %d", len(*chunks))
	}
	first, second := (*chunks)[0], (*chunks)[1]
	if first.Index != "0" || first.TotalChunks != "2" || first.TotalSize != fmt.Sprintf("%d", len(raw)) {
		t.Errorf("bad first chunk bookkeeping: %+v", first)
	}
	if second.Index != "1" || second.Offset != "4096" {
		t.Errorf("bad second chunk bookkeeping: %+v", second)
	}
	if first.AutoDelete != "0" || first.Type != "video/mp4" {
		t.Errorf("expected upload_auto_delete=0 and video/mp4, got %q/%q", first.AutoDelete, first.Type)
	}
	assembled := append(append([]byte{}, first.Body...), second.Body...)
	if string(assembled) != string(raw) {
		t.Errorf("assembled chunk data mismatch")
	}
}

func TestStreamainChunkRetryOn503(t *testing.T) {
	oldChunk := streamainChunkSize
	streamainChunkSize = 4
	defer func() { streamainChunkSize = oldChunk }()

	var mu sync.Mutex
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case streamainPagePath:
			w.Write([]byte(streamainTestPage))
		case "/upload":
			mu.Lock()
			calls++
			call := calls
			mu.Unlock()
			if call == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"type":"success","file_id":"R1","file_link":"https://streamain.com/en/R1/watch"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldBase := streamainBaseURL
	oldUpload := streamainUploadURL
	streamainBaseURL = ts.URL
	streamainUploadURL = ts.URL + "/upload"
	defer func() {
		streamainBaseURL = oldBase
		streamainUploadURL = oldUpload
	}()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "retry.mp4")
	if err := os.WriteFile(videoPath, []byte("abcd"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewStreamainUploader()
	u.client = ts.Client()

	link, err := u.Upload(videoPath)
	if err != nil {
		t.Fatalf("expected retry to succeed, got: %v", err)
	}
	if link != "https://streamain.com/en/R1/watch" {
		t.Errorf("got link %q", link)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Errorf("expected 2 chunk posts, got %d", calls)
	}
}

func TestStreamainRejectedMsgIsFatal(t *testing.T) {
	oldChunk := streamainChunkSize
	streamainChunkSize = 4
	defer func() { streamainChunkSize = oldChunk }()

	ts, _, _ := startStreamainTestServer(t, func(_, _ int) (int, string) {
		return http.StatusOK, `{"type":"error","msg":"Daily upload limit reached"}`
	})
	defer ts.Close()

	oldBase := streamainBaseURL
	oldUpload := streamainUploadURL
	streamainBaseURL = ts.URL
	streamainUploadURL = ts.URL + "/upload"
	defer func() {
		streamainBaseURL = oldBase
		streamainUploadURL = oldUpload
	}()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "rejected.mp4")
	if err := os.WriteFile(videoPath, []byte("abcd"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewStreamainUploader()
	u.client = ts.Client()

	_, err := u.Upload(videoPath)
	if err == nil || !strings.Contains(err.Error(), "Daily upload limit reached") {
		t.Errorf("expected structured rejection error, got: %v", err)
	}
}

func TestStreamainNonVideoRejected(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "notes.txt")
	if err := os.WriteFile(filePath, []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}
	u := NewStreamainUploader()
	if _, err := u.Upload(filePath); err == nil || !strings.Contains(err.Error(), "video/mp4") {
		t.Errorf("expected format rejection, got: %v", err)
	}
}

// TestStreamainCSRFRequired verifies a missing session page fails cleanly.
func TestStreamainCSRFRequired(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("<html><body>no csrf here</body></html>"))
	}))
	defer ts.Close()

	oldBase := streamainBaseURL
	streamainBaseURL = ts.URL
	defer func() { streamainBaseURL = oldBase }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "clip.mp4")
	if err := os.WriteFile(videoPath, []byte("abcd"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewStreamainUploader()
	u.client = ts.Client()
	if _, err := u.Upload(videoPath); err == nil || !strings.Contains(err.Error(), "csrf") {
		t.Errorf("expected csrf error, got: %v", err)
	}
}
