package channel

import "testing"

func TestEmbedURLFromLink(t *testing.T) {
	cases := []struct {
		host, link, want string
	}{
		// LuluStream's "/e/" watch page frame-busts; only "/embed/" can be iframed.
		{"LuluStream", "https://lulustream.com/AbC123xY.html", "https://lulustream.com/embed/AbC123xY"},
		{"LuluStream", "https://lulustream.com/e/AbC123xY", "https://lulustream.com/embed/AbC123xY"},
		{"LuluStream", "https://luluvdo.com/AbC123xY.html", "https://lulustream.com/embed/AbC123xY"},
		{"DoodStream", "https://dood.to/e/xyz789", "https://dood.to/e/xyz789"},
		{"VOE.sx", "https://voe.sx/abc123", "https://voe.sx/e/abc123"},
		{"Upload18", "https://upload18.to/play/index/cd90ffd5ba95", "https://upload18.to/play/index/cd90ffd5ba95"},
		// VikingFile's only embeddable URL is its own "/f/{hash}" file page.
		{"VikingFile", "https://vikingfile.com/f/wR3fvsPvHJ", "https://vikingfile.com/f/wR3fvsPvHJ"},
		{"VikingFile", "https://vik1ngf1le.online/f/wR3fvsPvHJ", "https://vikingfile.com/f/wR3fvsPvHJ"},
		{"LuluStream", "", ""},
	}
	for _, cse := range cases {
		if got := embedURLFromLink(cse.host, cse.link); got != cse.want {
			t.Errorf("embedURLFromLink(%q,%q) = %q, want %q", cse.host, cse.link, got, cse.want)
		}
	}
}
