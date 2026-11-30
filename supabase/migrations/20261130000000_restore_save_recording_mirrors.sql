-- Migration: 20261130000000_restore_save_recording_mirrors.sql
--
-- Restores thumbnail_mirrors, sprite_mirrors, and preview_mirrors persistence
-- inside save_recording_with_links (regressed in 20261101000000_resilient_instance_id.sql)
-- and mirrors them onto public.recordings as well as public.preview_images without
-- ever shrinking existing non-empty mirror maps.
--
-- Also backfills existing recordings rows from preview_images where recordings
-- mirror maps are currently empty.
--
-- Apply in the Supabase SQL editor (or `psql "$SUPABASE_DB_URL" -f thisfile`).

CREATE OR REPLACE FUNCTION public.save_recording_with_links(
  p_rec         jsonb,
  p_links       jsonb,
  p_preview     jsonb
)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = ''
AS $fn$
DECLARE
  v_id         uuid;
  v_filename   text;
  v_thumb      text;
  v_sprite     text;
  v_preview    text;
  v_embed_url  text;
BEGIN
  -- ── 1. Upsert recording ────────────────────────────────────────────
  v_filename  := p_rec->>'filename';
  v_thumb     := p_rec->>'thumbnail_url';
  v_sprite    := p_rec->>'sprite_url';
  v_preview   := p_rec->>'preview_url';
  v_embed_url := p_rec->>'embed_url';

  INSERT INTO public.recordings (
    username, filename, timestamp, room_title, tags, viewers,
    resolution, framerate, filesize, duration, gender, end_reason,
    embed_url, thumbnail_url, sprite_url, preview_url,
    thumbnail_mirrors, sprite_mirrors, preview_mirrors,
    instance_id
  ) VALUES (
    p_rec->>'username',
    v_filename,
    (p_rec->>'timestamp')::timestamptz,
    p_rec->>'room_title',
    ARRAY(
      SELECT jsonb_array_elements_text(
        CASE WHEN jsonb_typeof(p_rec->'tags') = 'array'
             THEN p_rec->'tags'
             ELSE '[]'::jsonb END
      )
    ),
    (p_rec->>'viewers')::int,
    p_rec->>'resolution',
    (p_rec->>'framerate')::int,
    (p_rec->>'filesize')::bigint,
    (p_rec->>'duration')::double precision,
    p_rec->>'gender',
    p_rec->>'end_reason',
    v_embed_url,
    v_thumb,
    v_sprite,
    v_preview,
    COALESCE(NULLIF(p_rec->'thumbnail_mirrors', 'null'::jsonb), '{}'::jsonb),
    COALESCE(NULLIF(p_rec->'sprite_mirrors',    'null'::jsonb), '{}'::jsonb),
    COALESCE(NULLIF(p_rec->'preview_mirrors',   'null'::jsonb), '{}'::jsonb),
    COALESCE(NULLIF(p_rec->>'instance_id', ''), 'default')
  )
  ON CONFLICT (filename) DO UPDATE SET
    username          = EXCLUDED.username,
    timestamp         = EXCLUDED.timestamp,
    room_title        = EXCLUDED.room_title,
    tags              = EXCLUDED.tags,
    viewers           = EXCLUDED.viewers,
    resolution        = EXCLUDED.resolution,
    framerate         = EXCLUDED.framerate,
    filesize          = EXCLUDED.filesize,
    duration          = EXCLUDED.duration,
    gender            = EXCLUDED.gender,
    end_reason        = EXCLUDED.end_reason,
    embed_url         = EXCLUDED.embed_url,
    thumbnail_url     = COALESCE(NULLIF(EXCLUDED.thumbnail_url, ''), recordings.thumbnail_url),
    sprite_url        = COALESCE(NULLIF(EXCLUDED.sprite_url,    ''), recordings.sprite_url),
    preview_url       = COALESCE(NULLIF(EXCLUDED.preview_url,   ''), recordings.preview_url),
    thumbnail_mirrors = CASE
      WHEN EXCLUDED.thumbnail_mirrors IS NOT NULL AND EXCLUDED.thumbnail_mirrors <> '{}'::jsonb
      THEN COALESCE(recordings.thumbnail_mirrors, '{}'::jsonb) || EXCLUDED.thumbnail_mirrors
      ELSE COALESCE(recordings.thumbnail_mirrors, '{}'::jsonb)
    END,
    sprite_mirrors    = CASE
      WHEN EXCLUDED.sprite_mirrors IS NOT NULL AND EXCLUDED.sprite_mirrors <> '{}'::jsonb
      THEN COALESCE(recordings.sprite_mirrors, '{}'::jsonb) || EXCLUDED.sprite_mirrors
      ELSE COALESCE(recordings.sprite_mirrors, '{}'::jsonb)
    END,
    preview_mirrors   = CASE
      WHEN EXCLUDED.preview_mirrors IS NOT NULL AND EXCLUDED.preview_mirrors <> '{}'::jsonb
      THEN COALESCE(recordings.preview_mirrors, '{}'::jsonb) || EXCLUDED.preview_mirrors
      ELSE COALESCE(recordings.preview_mirrors, '{}'::jsonb)
    END,
    instance_id       = EXCLUDED.instance_id,
    updated_at        = now()
  RETURNING id INTO v_id;

  -- ── 2. Upload links (delete-then-insert is atomic per-transaction) ─
  IF p_links IS NOT NULL AND jsonb_array_length(p_links) > 0 THEN
    DELETE FROM public.upload_links WHERE recording_id = v_id;

    INSERT INTO public.upload_links (recording_id, host, url, instance_id)
    SELECT
      v_id,
      l->>'host',
      l->>'url',
      COALESCE(NULLIF(l->>'instance_id', ''), 'default')
    FROM jsonb_array_elements(p_links) l;
  END IF;

  -- ── 3. Preview images ──────────────────────────────────────────────
  IF p_preview IS NOT NULL AND jsonb_typeof(p_preview) = 'object' THEN
    INSERT INTO public.preview_images (
      filename, recording_id, thumbnail_url, sprite_url, preview_url,
      thumbnail_mirrors, sprite_mirrors, preview_mirrors,
      sprite_vtt_url, instance_id, uploaded_at
    ) VALUES (
      v_filename,
      v_id,
      p_preview->>'thumbnail_url',
      p_preview->>'sprite_url',
      p_preview->>'preview_url',
      COALESCE(NULLIF(p_preview->'thumbnail_mirrors', 'null'::jsonb), '{}'::jsonb),
      COALESCE(NULLIF(p_preview->'sprite_mirrors',    'null'::jsonb), '{}'::jsonb),
      COALESCE(NULLIF(p_preview->'preview_mirrors',   'null'::jsonb), '{}'::jsonb),
      p_preview->>'sprite_vtt_url',
      COALESCE(NULLIF(p_preview->>'instance_id', ''), 'default'),
      COALESCE(NULLIF(p_preview->>'uploaded_at', '')::timestamptz, now())
    )
    ON CONFLICT (filename) DO UPDATE SET
      recording_id      = EXCLUDED.recording_id,
      thumbnail_url     = COALESCE(NULLIF(EXCLUDED.thumbnail_url, ''), preview_images.thumbnail_url),
      sprite_url        = COALESCE(NULLIF(EXCLUDED.sprite_url,    ''), preview_images.sprite_url),
      preview_url       = COALESCE(NULLIF(EXCLUDED.preview_url,   ''), preview_images.preview_url),
      thumbnail_mirrors = CASE
        WHEN EXCLUDED.thumbnail_mirrors IS NOT NULL AND EXCLUDED.thumbnail_mirrors <> '{}'::jsonb
        THEN COALESCE(preview_images.thumbnail_mirrors, '{}'::jsonb) || EXCLUDED.thumbnail_mirrors
        ELSE COALESCE(preview_images.thumbnail_mirrors, '{}'::jsonb)
      END,
      sprite_mirrors    = CASE
        WHEN EXCLUDED.sprite_mirrors IS NOT NULL AND EXCLUDED.sprite_mirrors <> '{}'::jsonb
        THEN COALESCE(preview_images.sprite_mirrors, '{}'::jsonb) || EXCLUDED.sprite_mirrors
        ELSE COALESCE(preview_images.sprite_mirrors, '{}'::jsonb)
      END,
      preview_mirrors   = CASE
        WHEN EXCLUDED.preview_mirrors IS NOT NULL AND EXCLUDED.preview_mirrors <> '{}'::jsonb
        THEN COALESCE(preview_images.preview_mirrors, '{}'::jsonb) || EXCLUDED.preview_mirrors
        ELSE COALESCE(preview_images.preview_mirrors, '{}'::jsonb)
      END,
      sprite_vtt_url    = COALESCE(EXCLUDED.sprite_vtt_url, preview_images.sprite_vtt_url),
      instance_id       = EXCLUDED.instance_id,
      uploaded_at       = EXCLUDED.uploaded_at;
  END IF;

  RETURN v_id::text;
END;
$fn$;

REVOKE ALL ON FUNCTION public.save_recording_with_links(jsonb, jsonb, jsonb) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.save_recording_with_links(jsonb, jsonb, jsonb) TO service_role;

-- One-time backfill: sync populated mirror maps from preview_images -> recordings.
UPDATE public.recordings r
SET
  thumbnail_mirrors = CASE
    WHEN p.thumbnail_mirrors IS NOT NULL AND p.thumbnail_mirrors <> '{}'::jsonb
    THEN COALESCE(r.thumbnail_mirrors, '{}'::jsonb) || p.thumbnail_mirrors
    ELSE COALESCE(r.thumbnail_mirrors, '{}'::jsonb)
  END,
  sprite_mirrors = CASE
    WHEN p.sprite_mirrors IS NOT NULL AND p.sprite_mirrors <> '{}'::jsonb
    THEN COALESCE(r.sprite_mirrors, '{}'::jsonb) || p.sprite_mirrors
    ELSE COALESCE(r.sprite_mirrors, '{}'::jsonb)
  END,
  preview_mirrors = CASE
    WHEN p.preview_mirrors IS NOT NULL AND p.preview_mirrors <> '{}'::jsonb
    THEN COALESCE(r.preview_mirrors, '{}'::jsonb) || p.preview_mirrors
    ELSE COALESCE(r.preview_mirrors, '{}'::jsonb)
  END
FROM public.preview_images p
WHERE p.recording_id = r.id
  AND (
    (p.thumbnail_mirrors IS NOT NULL AND p.thumbnail_mirrors <> '{}'::jsonb)
    OR (p.sprite_mirrors IS NOT NULL AND p.sprite_mirrors <> '{}'::jsonb)
    OR (p.preview_mirrors IS NOT NULL AND p.preview_mirrors <> '{}'::jsonb)
  );

NOTIFY pgrst, 'reload schema';
