package uploader

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestVikingFileMultipartUploadSuccess(t *testing.T) {
	const rawData = "hello-vikingfile-multipart-video-bytes!"
	var mu sync.Mutex
	parts := map[string][]byte{}
	var completeForm string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/get-upload-url":
			if err := r.ParseForm(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if r.FormValue("size") != "39" {
				http.Error(w, "unexpected size", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"uploadId":    "up_vf_123",
				"key":         "obj_key_xyz",
				"partSize":    15,
				"numberParts": 3,
				"urls": []string{
					"http://" + r.Host + "/s3/part/1",
					"http://" + r.Host + "/s3/part/2",
					"http://" + r.Host + "/s3/part/3",
				},
			})
		case "/s3/part/1", "/s3/part/2", "/s3/part/3":
			if r.Method != "PUT" {
				http.Error(w, "expected PUT", http.StatusMethodNotAllowed)
				return
			}
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			partID := filepath.Base(r.URL.Path)
			mu.Lock()
			parts[partID] = b
			mu.Unlock()
			w.Header().Set("ETag", `"etag-`+partID+`"`)
			w.WriteHeader(http.StatusOK)
		case "/complete-upload":
			if err := r.ParseForm(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			completeForm = r.Form.Encode()
			if r.FormValue("key") != "obj_key_xyz" || r.FormValue("uploadId") != "up_vf_123" || r.FormValue("user") != "" {
				http.Error(w, "bad complete params", http.StatusBadRequest)
				return
			}
			if r.FormValue("parts[0][ETag]") != "etag-1" || r.FormValue("parts[1][ETag]") != "etag-2" || r.FormValue("parts[2][ETag]") != "etag-3" {
				http.Error(w, "bad etags: "+completeForm, http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"name": "sample.mp4",
				"size": len(rawData),
				"hash": "TPRSfLvcIu",
				"url":  "https://vikingfile.com/f/TPRSfLvcIu",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldAPI := vikingFileAPIBase
	vikingFileAPIBase = ts.URL
	defer func() { vikingFileAPIBase = oldAPI }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "sample.mp4")
	if err := os.WriteFile(videoPath, []byte(rawData), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewVikingFileUploader()
	u.client = ts.Client()

	var progressCalled bool
	link, err := u.UploadWithProgress(videoPath, func(host string, current, total int64) {
		if host == "VikingFile" && total == int64(len(rawData)) {
			progressCalled = true
		}
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if link != "https://vikingfile.com/f/TPRSfLvcIu" {
		t.Errorf("got link %q, want %q", link, "https://vikingfile.com/f/TPRSfLvcIu")
	}
	if !progressCalled {
		t.Error("expected progress callback for VikingFile")
	}
	assembled := bytes.Join([][]byte{parts["1"], parts["2"], parts["3"]}, nil)
	if string(assembled) != rawData {
		t.Errorf("assembled data = %q, want %q", string(assembled), rawData)
	}
}

func TestVikingFilePartRetryOn503(t *testing.T) {	var part1Calls int
	var mu sync.Mutex

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/get-upload-url":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"uploadId":    "up_retry",
				"key":         "key_retry",
				"partSize":    1024,
				"numberParts": 1,
				"urls":        []string{"http://" + r.Host + "/s3/part/1"},
			})
		case "/s3/part/1":
			mu.Lock()
			part1Calls++
			call := part1Calls
			mu.Unlock()
			if call == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("ETag", `"ok-etag-1"`)
			w.WriteHeader(http.StatusOK)
		case "/complete-upload":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{
				"hash": "RetryOk99",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	oldAPI := vikingFileAPIBase
	vikingFileAPIBase = ts.URL
	defer func() { vikingFileAPIBase = oldAPI }()

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "retry.mp4")
	if err := os.WriteFile(videoPath, []byte("retry-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewVikingFileUploader()
	u.client = ts.Client()

	link, err := u.Upload(videoPath)
	if err != nil {
		t.Fatalf("expected retry to succeed, got: %v", err)
	}
	if link != vikingFileViewBase+"/f/RetryOk99" {
		t.Errorf("got link %q, want %q", link, vikingFileViewBase+"/f/RetryOk99")
	}
	if part1Calls != 2 {
		t.Errorf("expected 2 attempts on part 1, got %d", part1Calls)
	}
}

// TestVikingFileCompleteSizeAsString is the regression guard for the live
// failure `complete upload: decode complete-upload response: json: cannot
// unmarshal string into Go struct field vikingFileCompleteResponse.size of
// type int64`. The API encodes size as a quoted string even though the
// documented shape is a number.
func TestVikingFileCompleteSizeAsString(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int64
	}{
		{"quoted string", `{"name":"a.mp4","size":"4912345","hash":"abc123"}`, 4912345},
		{"number", `{"name":"a.mp4","size":4912345,"hash":"abc123"}`, 4912345},
		{"quoted float", `{"size":"4912345.0"}`, 4912345},
		{"null", `{"size":null}`, 0},
		{"empty string", `{"size":""}`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out vikingFileCompleteResponse
			if err := json.Unmarshal([]byte(tc.body), &out); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if int64(out.Size) != tc.want {
				t.Errorf("size = %d, want %d", out.Size, tc.want)
			}
			if tc.want > 0 && out.Hash == "" && tc.name == "quoted string" {
				t.Error("hash should still be parsed alongside the quoted size")
			}
		})
	}

	var out vikingFileCompleteResponse
	if err := json.Unmarshal([]byte(`{"size":"not-a-number"}`), &out); err == nil {
		t.Fatal("expected an error for a non-numeric size")
	}
}
