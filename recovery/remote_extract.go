package recovery

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/teacat/chaturbate-dvr/config"
)

var (
	voeRedirectRe = regexp.MustCompile(`window\.location\.href\s*=\s*'([^']+)'`)
	voeBlobRe     = regexp.MustCompile(`<script type="application/json"[^>]*>\s*\["([^"]+)"\]`)
)

// SpriteThumb downloads an existing 4x4 sprite sheet and crops tile 1 (col 1,
// row 0, near the ~10% mark) into a 1280x720 JPEG thumbnail in workDir.
func SpriteThumb(spriteURL, workDir, tag string) (string, error) {
	if strings.TrimSpace(spriteURL) == "" {
		return "", fmt.Errorf("empty sprite URL")
	}
	client := &http.Client{Timeout: 60 * time.Second}
	req, err := http.NewRequest("GET", spriteURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", browserUA)
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("download sprite: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("download sprite: HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 20<<20))
	if err != nil {
		return "", fmt.Errorf("read sprite: %w", err)
	}
	if len(body) < 10_000 {
		return "", fmt.Errorf("sprite too small (%d bytes)", len(body))
	}

	safe := sanitizeName(tag)
	spritePath := filepath.Join(workDir, "sprite_"+safe+"_"+fmt.Sprintf("%d", time.Now().UnixNano())+".jpg")
	thumbPath := filepath.Join(workDir, "thumb_sprite_"+safe+"_"+fmt.Sprintf("%d", time.Now().UnixNano())+".jpg")
	if err := os.WriteFile(spritePath, body, 0o600); err != nil {
		return "", err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	args := []string{
		"-y", "-hide_banner", "-loglevel", "error",
		"-i", spritePath,
		"-vf", fmt.Sprintf(
			"crop=iw/4:ih/4:iw/4:0,scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2",
			thumbWidth, thumbHeight, thumbWidth, thumbHeight,
		),
		"-frames:v", "1",
		"-c:v", "mjpeg",
		"-q:v", "5",
		thumbPath,
	}
	if out, err := config.FFmpegCommandContext(ctx, args...).CombinedOutput(); err != nil {
		return "", fmt.Errorf("ffmpeg sprite crop: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	if fi, err := os.Stat(thumbPath); err != nil || fi.Size() < 5000 {
		return "", fmt.Errorf("sprite thumbnail too small or missing")
	}
	return thumbPath, nil
}

// VOEThumb resolves a VOE.sx embed/share page to its underlying HLS/MP4 stream
// and extracts a 1280x720 JPEG thumbnail frame into workDir.
func VOEThumb(voeURL, workDir, tag string, durSec float64) (string, error) {
	if strings.TrimSpace(voeURL) == "" {
		return "", fmt.Errorf("empty VOE URL")
	}
	client := &http.Client{Timeout: 45 * time.Second}
	dec, err := decodeVOEPlayer(client, voeURL)
	if err != nil {
		return "", err
	}

	streamURL := dec.Source
	if streamURL == "" {
		streamURL = dec.DirectAccessURL
	}
	if streamURL == "" {
		return "", fmt.Errorf("VOE player JSON has no stream URL")
	}

	seekSec := seekOffset(durSec)
	if durSec <= 0 {
		if probed, pErr := probeStreamDuration(streamURL); pErr == nil && probed > 0 {
			seekSec = seekOffset(probed)
		}
	}

	safe := sanitizeName(tag)
	thumbPath := filepath.Join(workDir, "thumb_voe_"+safe+"_"+fmt.Sprintf("%d", time.Now().UnixNano())+".jpg")
	if err := extractStreamFrame(streamURL, seekSec, thumbPath); err != nil {
		if dec.DirectAccessURL != "" && dec.DirectAccessURL != streamURL {
			if dErr := extractStreamFrame(dec.DirectAccessURL, seekSec, thumbPath); dErr == nil {
				return thumbPath, nil
			}
		}
		return "", err
	}
	return thumbPath, nil
}

type voePlayerSource struct {
	Source          string `json:"source"`
	DirectAccessURL string `json:"direct_access_url"`
}

func decodeVOEPlayer(client *http.Client, rawURL string) (voePlayerSource, error) {
	var out voePlayerSource
	u := rawURL
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequest("GET", u, nil)
		if err != nil {
			return out, err
		}
		req.Header.Set("User-Agent", browserUA)
		req.Header.Set("Referer", "https://voe.sx/")
		resp, err := client.Do(req)
		if err != nil {
			return out, fmt.Errorf("GET %s: %w", u, err)
		}
		var sb strings.Builder
		_, rerr := io.Copy(&sb, io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		if rerr != nil {
			return out, rerr
		}
		html := sb.String()
		if rm := voeRedirectRe.FindStringSubmatch(html); rm != nil {
			u = rm[1]
			if strings.HasPrefix(u, "/") {
				segs := strings.SplitN(rawURL, "/", 4)
				if len(segs) >= 3 {
					u = strings.Join(segs[:3], "/") + u
				}
			}
			continue
		}
		m := voeBlobRe.FindStringSubmatch(html)
		if m == nil {
			return out, fmt.Errorf("encoded VOE player blob not found")
		}
		return decryptVOEBlob(m[1])
	}
	return out, fmt.Errorf("too many VOE redirects")
}

func decryptVOEBlob(blob string) (voePlayerSource, error) {
	var out voePlayerSource
	var step1 strings.Builder
	for _, r := range blob {
		switch {
		case r >= 'a' && r <= 'z':
			step1.WriteRune('a' + (r-'a'+13)%26)
		case r >= 'A' && r <= 'Z':
			step1.WriteRune('A' + (r-'A'+13)%26)
		default:
			step1.WriteRune(r)
		}
	}
	s := step1.String()
	for _, p := range []string{"@$", "^^", "~@", "%?", "*~", "!!", "#&"} {
		s = strings.ReplaceAll(s, p, "")
	}
	s = strings.ReplaceAll(s, "_", "")
	decoded1, err := decodeB64Padded(s)
	if err != nil {
		return out, fmt.Errorf("voe b64 step1: %w", err)
	}
	shifted := make([]rune, 0, len(decoded1))
	for _, r := range decoded1 {
		shifted = append(shifted, r-3)
	}
	for i, j := 0, len(shifted)-1; i < j; i, j = i+1, j-1 {
		shifted[i], shifted[j] = shifted[j], shifted[i]
	}
	final, err := decodeB64Padded(string(shifted))
	if err != nil {
		return out, fmt.Errorf("voe b64 final: %w", err)
	}
	if err := json.Unmarshal([]byte(final), &out); err != nil {
		return out, err
	}
	return out, nil
}

func decodeB64Padded(s string) (string, error) {
	if pad := len(s) % 4; pad != 0 {
		s += strings.Repeat("=", 4-pad)
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func seekOffset(durSec float64) float64 {
	if durSec <= 0 {
		return 120
	}
	t := durSec * 0.1
	if t < 5 {
		return 5
	}
	return t
}

func probeStreamDuration(streamURL string) (float64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out, err := config.FFprobeCommandContext(ctx,
		"-v", "error", "-show_entries", "format=duration",
		"-of", "json", streamURL,
	).Output()
	if err != nil {
		return 0, err
	}
	var pr struct {
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if err := json.Unmarshal(out, &pr); err != nil {
		return 0, err
	}
	return strconv.ParseFloat(pr.Format.Duration, 64)
}

func extractStreamFrame(streamURL string, seekSec float64, outPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	i := int(seekSec)
	tc := fmt.Sprintf("%02d:%02d:%02d", i/3600, (i/60)%60, i%60)
	args := []string{
		"-y", "-hide_banner", "-loglevel", "error",
		"-ss", tc,
		"-i", streamURL,
		"-frames:v", "1",
		"-vf", fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2", thumbWidth, thumbHeight, thumbWidth, thumbHeight),
		"-c:v", "mjpeg",
		"-q:v", "5",
		outPath,
	}
	if out, err := config.FFmpegCommandContext(ctx, args...).CombinedOutput(); err != nil {
		return fmt.Errorf("ffmpeg: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	if fi, err := os.Stat(outPath); err != nil || fi.Size() < 5000 {
		return fmt.Errorf("thumbnail too small or missing")
	}
	return nil
}
