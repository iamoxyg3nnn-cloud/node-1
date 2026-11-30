package manager

import (
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/recovery"
	"github.com/teacat/chaturbate-dvr/server"
	"github.com/teacat/chaturbate-dvr/uploader"
)

// remoteThumbCooldown is how long a single node waits before re-attempting a
// recording whose remote-thumbnail recovery failed. It prevents the every-30-min
// sweep from hammering Streamtape with the same unfixable file on every
// tick, while still retrying failures on a normal cadence.
const remoteThumbCooldown = 3 * time.Hour

// remoteThumbPacing spaces out remote downloads/uploads so a mass recovery never
// trips image-host rate limits or Streamtape's ticket rate limiter.
const remoteThumbPacing = 3 * time.Second

// remoteThumbState holds per-node, in-memory cooldowns for remote recovery.
var (
	remoteThumbMu   sync.Mutex
	remoteThumbLast = map[string]time.Time{}
)

// SyncRemoteThumbnails restores a static thumbnail for recordings whose local
// video is no longer on disk but which still exist on an upload host — Streamtape
// (partial Range download of the head, render a frame). It runs alongside the cheap DB->DB copy in server.SyncRecordingsThumbnails.
//
// It is safe to call on every sweep from every node: records whose recovery
// succeeds drop out of the missing-thumbnail set, and failures are cooled down
// so the fleet does not re-download the same unfixable file on every 30-minute
// tick.
//
// The cooldown is enforced two ways: a cheap in-process map (remoteThumbLast)
// and, crucially, a fleet-wide lease on recordings.thumb_attempt_at taken via
// database.Client.ClaimRecordingThumbAttempt. The per-process map alone cannot
// coordinate nodes, so before the lease every one of the fleet's nodes
// independently picked up the same 18 recordings and re-downloaded them — 15x
// the intended load on Streamtape's ticket limiter. The lease is claimed before
// the download starts, so one node wins each cooldown window.
func (m *Manager) SyncRemoteThumbnails() {
	remoteThumbMu.Lock()
	if m.remoteThumbScanning {
		remoteThumbMu.Unlock()
		return
	}
	m.remoteThumbScanning = true
	remoteThumbMu.Unlock()
	defer func() {
		remoteThumbMu.Lock()
		m.remoteThumbScanning = false
		remoteThumbMu.Unlock()
	}()

	client := server.GetDBClient()
	if client == nil {
		return
	}

	stLogin := server.Config.StreamtapeLogin
	stKey := server.Config.StreamtapeKey

	// Load upload links and existing sprite URLs once before iterating recordings.
	links, err := client.GetAllUploadLinks()
	if err != nil {
		log.Printf("[remote-thumb] could not load upload links: %v", err)
		return
	}
	linksByRec := map[string][]database.UploadLink{}
	for _, l := range links {
		linksByRec[l.RecordingID] = append(linksByRec[l.RecordingID], l)
	}
	previews := server.LoadAllPreviewLinks()

	recordings, err := client.GetRecordingsMissingThumbnails()
	if err != nil {
		log.Printf("[remote-thumb] could not load recordings: %v", err)
		return
	}
	if len(recordings) == 0 {
		return
	}

	workDir, err := os.MkdirTemp("", "remote-thumb")
	if err != nil {
		log.Printf("[remote-thumb] temp dir: %v", err)
		return
	}
	defer os.RemoveAll(workDir)

	imgUploader := uploader.NewMultiImageUploader()
	recovered := 0
	attempted := 0
	for i := range recordings {
		rec := &recordings[i]
		if rec.ThumbnailURL != "" {
			continue
		}
		remoteThumbMu.Lock()
		last, seen := remoteThumbLast[rec.Filename]
		remoteThumbMu.Unlock()
		if seen && time.Since(last) < remoteThumbCooldown {
			continue
		}
		// Take the fleet-wide lease so only one node in the fleet attempts this
		// recording per cooldown window. If the lease column is not deployed yet
		// we degrade to the old per-node behaviour rather than skipping recovery.
		claimed, err := client.ClaimRecordingThumbAttempt(rec.Filename, remoteThumbCooldown)
		if err != nil {
			if !database.RecordingThumbAttemptColumnMissing(err) {
				log.Printf("[remote-thumb] %s: lease claim failed: %v", rec.Filename, err)
				continue
			}
			claimed = true // pre-migration schema: no fleet coordination available
		}
		if !claimed {
			// Another node holds the lease for this window.
			continue
		}
		// Find recovery sources among existing sprite sheets, VOE.sx, and Streamtape.
		spriteURL := rec.SpriteURL
		if spriteURL == "" {
			if prev, ok := previews[rec.Filename]; ok && prev[1] != "" {
				spriteURL = prev[1]
			} else if strings.HasSuffix(rec.Filename, ".merged.mp4") {
				if prev, ok := previews[strings.TrimSuffix(rec.Filename, ".merged.mp4")]; ok && prev[1] != "" {
					spriteURL = prev[1]
				}
			}
		}
		var voeURL, stCode string
		for _, l := range linksByRec[rec.ID] {
			host := strings.ToLower(l.Host)
			if l.URL == "" {
				continue
			}
			switch {
			case strings.Contains(host, "voe") && voeURL == "":
				voeURL = l.URL
			case strings.Contains(host, "streamtape") && stCode == "":
				if c := recovery.ExtractStreamtapeCode(l.URL); c != "" {
					stCode = c
				}
			}
		}

		var (
			localImg  string
			recoverRR error
		)
		if spriteURL != "" {
			attempted++
			if img, err := recovery.SpriteThumb(spriteURL, workDir, rec.Filename); err != nil {
				log.Printf("[remote-thumb] %s: sprite recover failed (%v)", rec.Filename, err)
				recoverRR = err
			} else {
				localImg = img
			}
		}
		if localImg == "" && voeURL != "" {
			attempted++
			if img, err := recovery.VOEThumb(voeURL, workDir, rec.Filename, rec.Duration); err != nil {
				log.Printf("[remote-thumb] %s: voe recover failed (%v)", rec.Filename, err)
				recoverRR = err
			} else {
				localImg = img
			}
		}
		if localImg == "" && stCode != "" && stLogin != "" && stKey != "" {
			attempted++
			if img, err := recovery.StreamtapeThumb(stCode, workDir, stLogin, stKey, 4, 2, 0); err != nil {
				log.Printf("[remote-thumb] %s: streamtape recover failed (%v)", rec.Filename, err)
				recoverRR = err
			} else {
				localImg = img
			}
		}
		if recoverRR != nil && localImg == "" {
			log.Printf("[remote-thumb] %s: recover failed: %v", rec.Filename, recoverRR)
			markRemoteThumbFailed(rec.Filename)
			continue
		}
		if localImg == "" {
			log.Printf("[remote-thumb] %s: no recoverable thumbnail (no sprite/VOE/Streamtape source)", rec.Filename)
			markRemoteThumbFailed(rec.Filename)
			continue
		}

		// Upload the recovered image through the standard image pipeline.
		results := imgUploader.UploadToAll(localImg, nil)
		mirrors := map[string]string{}
		var primary string
		for _, r := range results {
			if r.Err == nil && r.URL != "" {
				mirrors[r.Host] = r.URL
				if primary == "" {
					primary = r.URL
				}
			}
		}
		if primary == "" {
			log.Printf("[remote-thumb] %s: no image host accepted the thumbnail", rec.Filename)
			markRemoteThumbFailed(rec.Filename)
			continue
		}

		// Persist to both tables, keeping any existing sprite URL and storing mirrors.
		if err := server.UpdateRecordingThumbnailsWithMirrors(rec.Filename, primary, spriteURL, "", mirrors, nil, nil); err != nil {
			log.Printf("[remote-thumb] %s: patch recordings: %v", rec.Filename, err)
			markRemoteThumbFailed(rec.Filename)
			continue
		}
		if err := server.SavePreviewLinks(rec.Filename, primary, spriteURL, "", mirrors, nil, nil); err != nil {
			log.Printf("[remote-thumb] %s: patch preview_images: %v", rec.Filename, err)
		}
		log.Printf("[remote-thumb] %s: recovered -> %s (%d host mirrors)", rec.Filename, primary, len(mirrors))
		recovered++
		time.Sleep(remoteThumbPacing)
	}
	if recovered > 0 {
		log.Printf("[remote-thumb] recovered thumbnails for %d recording(s) (%d attempted)", recovered, attempted)
	}
}

// markRemoteThumbFailed records a failed recovery attempt for cooldown tracking.
// The fleet-wide lease was already stamped by ClaimRecordingThumbAttempt before
// the attempt began, so a crash mid-download also backs the fleet off instead of
// re-hammering the host.
func markRemoteThumbFailed(filename string) {
	remoteThumbMu.Lock()
	remoteThumbLast[filename] = time.Now()
	remoteThumbMu.Unlock()
}
