package internal

import (
	"net/http"
	"net/url"
	"testing"
)

// TestMediaTransportRouting guards the MMCDN mitigation: Chaturbate's edge
// (live.mmcdn.com) rejects Go's default TLS fingerprint with "403 w3: Forbidden"
// and only accepts the browser fingerprint, so it must go through httpcloak.
// Other CDNs (Stripchat's doppiocdn) keep the direct path.
func TestMediaTransportRouting(t *testing.T) {
	cases := []struct {
		raw     string
		wantDef bool // shouldUseDefaultTransport
		wantMed bool // isMediaHost
	}{
		{"https://edge11-sin.live.mmcdn.com/v1/edge/streams/x/llhls.m3u8?token=a", false, true},
		{"https://thumb.live.mmcdn.com/ri/x.jpg", false, true},
		{"https://edge1.doppiocdn.net/hls/x.m3u8", true, false},
		{"https://chaturbate.com/api/x", false, false},
		{"https://www.cb.xxx/api/x", false, false}, // deployment domain: must use cloak, never plain Go TLS
		{"http://example.com/x", true, false},
	}
	for _, c := range cases {
		u, err := url.Parse(c.raw)
		if err != nil {
			t.Fatalf("parse %s: %v", c.raw, err)
		}
		req := &http.Request{URL: u, Method: "GET"}
		if got := shouldUseDefaultTransport(req); got != c.wantDef {
			t.Errorf("%s: shouldUseDefaultTransport=%v want %v", c.raw, got, c.wantDef)
		}
		if got := isMediaHost(u.Host); got != c.wantMed {
			t.Errorf("%s: isMediaHost=%v want %v", c.raw, got, c.wantMed)
		}
	}
}
