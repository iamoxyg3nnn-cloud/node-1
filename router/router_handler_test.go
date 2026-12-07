package router

import "testing"

func TestBuildHostPlayersGeneratesEmbeds(t *testing.T) {
	players := buildHostPlayers(map[string]string{
		"GoFile":     "https://gofile.io/d/example",
		"VikingFile": "https://vikingfile.com/f/example123",
		"VOE.sx":     "https://voe.sx/abc123",
		"Streamtape": "https://streamtape.com/e/AbCdEf1234/",
	})

	byHost := map[string]hostPlayer{}
	for _, player := range players {
		byHost[player.Host] = player
	}

	if got := byHost["GoFile"].EmbedURL; got != "" {
		t.Fatalf("GoFile embed URL = %q", got)
	}
	if got := byHost["GoFile"].VideoURL; got != "" {
		t.Fatalf("GoFile video URL = %q", got)
	}
	if got := byHost["VikingFile"].EmbedURL; got != "https://vikingfile.com/f/example123" {
		t.Fatalf("VikingFile embed URL = %q", got)
	}
	if got := byHost["VikingFile"].VideoURL; got != "" {
		t.Fatalf("VikingFile video URL = %q", got)
	}
	if got := byHost["VOE.sx"].EmbedURL; got != "https://voe.sx/e/abc123" {
		t.Fatalf("VOE embed URL = %q", got)
	}
	// Streamtape no longer embeds (iframe shows "video not available"); it plays
	// through the same-origin relay instead.
	st := byHost["Streamtape"]
	if st.EmbedURL != "" {
		t.Fatalf("Streamtape embed URL = %q, want empty (relay path)", st.EmbedURL)
	}
	if want := "/api/play/streamtape/AbCdEf1234"; st.VideoURL != want {
		t.Fatalf("Streamtape video URL = %q, want %q", st.VideoURL, want)
	}
}

// TestVikingFileEmbedURL pins VikingFile's official embed shape: the host has
// no /e/ or /embed/ player, so the "/f/{hash}" watch page itself is what its
// "Embed code" box iframes. Rotated mirror domains must be rewritten back to
// the canonical host so a retired mirror cannot poison the archive.
func TestVikingFileEmbedURL(t *testing.T) {
	cases := []struct {
		host, link, wantEmbed string
	}{
		{"VikingFile", "https://vikingfile.com/f/example123", "https://vikingfile.com/f/example123"},
		{"VikingFile", "https://vikingfile.com/f/example123/", "https://vikingfile.com/f/example123"},
		{"VikingFile", "https://vik1ngf1le.online/f/example123", "https://vikingfile.com/f/example123"},
		{"vikingfile", "https://vikingfile.com/f/example123?x=1", "https://vikingfile.com/f/example123"},
		{"VikingFile", "", ""},
	}
	for _, cse := range cases {
		if got := embedURLForHostLink(cse.host, cse.link); got != cse.wantEmbed {
			t.Errorf("embedURLForHostLink(%q,%q) = %q, want %q", cse.host, cse.link, got, cse.wantEmbed)
		}
		if got := videoURLForHostLink(cse.host, cse.link); got != "" {
			t.Errorf("videoURLForHostLink(%q,%q) = %q, want empty (embed only)", cse.host, cse.link, got)
		}
	}
}
