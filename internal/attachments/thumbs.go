package attachments

import (
	"context"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"os"
	"path/filepath"
	"strings"

	"github.com/disintegration/imaging"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// ErrThumbOversized indicates an image whose pixel count exceeds the decode
// guard (default 80M pixels). It is non-fatal: the original still transfers
// upstream and clients fall back to the file icon.
var ErrThumbOversized = errors.New("attachments: image too large for thumbnail")

// generateThumbForRow writes thumb.jpg (if missing) for an image row and
// returns its dataDir-relative path. Non-image rows and decode failures return
// an error; callers treat thumbnail failure as non-fatal.
func (s *Service) generateThumbForRow(row *Attachment) (string, error) {
	if row == nil || row.Kind != KindImage {
		return "", ErrThumbUnavailable
	}
	if row.ThumbPath != nil && strings.TrimSpace(*row.ThumbPath) != "" {
		if abs, err := s.thumbAbsPath(*row.ThumbPath); err == nil {
			if _, serr := os.Stat(abs); serr == nil {
				return *row.ThumbPath, nil
			}
		}
	}
	origAbs, err := s.originalAbsPath(row)
	if err != nil {
		return "", err
	}
	if _, serr := os.Stat(origAbs); serr != nil {
		return "", serr
	}
	thumbAbs := filepath.Join(s.dataDir, filepath.FromSlash(s.relThumbPath(row.ClientFileID)))
	if err := generateThumbFile(origAbs, thumbAbs, s.thumbMaxPixels, s.thumbDim); err != nil {
		return "", err
	}
	return s.relThumbPath(row.ClientFileID), nil
}

// generateThumbFile decodes the original with a pixel-count guard
// (image.DecodeConfig first) and writes a JPEG thumbnail whose longest side is
// at most maxDim (aspect preserved, JPEG quality 80).
func generateThumbFile(origPath, thumbPath string, maxPixels int64, maxDim int) error {
	if maxDim <= 0 {
		maxDim = DefaultThumbMaxDimension
	}
	if maxPixels <= 0 {
		maxPixels = DefaultThumbMaxPixels
	}
	f, err := os.Open(origPath)
	if err != nil {
		return fmt.Errorf("attachments: open image: %w", err)
	}
	cfg, _, err := image.DecodeConfig(f)
	_ = f.Close()
	if err != nil {
		return fmt.Errorf("attachments: decode image config: %w", err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		return errors.New("attachments: invalid image dimensions")
	}
	if int64(cfg.Width)*int64(cfg.Height) > maxPixels {
		return fmt.Errorf("%w: %dx%d exceeds %d pixels", ErrThumbOversized, cfg.Width, cfg.Height, maxPixels)
	}
	src, err := imaging.Open(origPath)
	if err != nil {
		return fmt.Errorf("attachments: decode image: %w", err)
	}
	thumb := imaging.Fit(src, maxDim, maxDim, imaging.Lanczos)

	dir := filepath.Dir(thumbPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("attachments: create thumb dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".thumb-*.tmp")
	if err != nil {
		return fmt.Errorf("attachments: create temp thumb: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := jpeg.Encode(tmp, thumb, &jpeg.Options{Quality: DefaultThumbQuality}); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("attachments: encode thumb: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, thumbPath); err != nil {
		return fmt.Errorf("attachments: install thumb: %w", err)
	}
	cleanup = false
	return nil
}

// ThumbPathFor returns the absolute path of the JPEG thumbnail for an image
// attachment, lazily generating it once if missing. Non-image attachments and
// undecodable/oversized images return ErrThumbUnavailable (handlers map it to
// HTTP 404 code 40404 so clients fall back to a generic file icon).
func (s *Service) ThumbPathFor(ctx context.Context, p tenancy.Principal, clientFileID string) (string, error) {
	row, err := s.getAttachmentChecked(ctx, p, clientFileID)
	if err != nil {
		return "", err
	}
	if row.Kind != KindImage {
		return "", ErrThumbUnavailable
	}
	if row.ThumbPath != nil && strings.TrimSpace(*row.ThumbPath) != "" {
		if abs, aerr := s.thumbAbsPath(*row.ThumbPath); aerr == nil {
			if _, serr := os.Stat(abs); serr == nil {
				s.touchAccess(ctx, clientFileID)
				return abs, nil
			}
		}
	}

	unlock := s.locks.Lock(clientFileID)
	defer unlock()
	row, err = s.getAttachment(ctx, clientFileID)
	if err != nil {
		return "", err
	}
	if row.Kind != KindImage {
		return "", ErrThumbUnavailable
	}
	if row.ThumbPath != nil && strings.TrimSpace(*row.ThumbPath) != "" {
		if abs, aerr := s.thumbAbsPath(*row.ThumbPath); aerr == nil {
			if _, serr := os.Stat(abs); serr == nil {
				s.touchAccess(ctx, clientFileID)
				return abs, nil
			}
		}
	}
	rel, gerr := s.generateThumbForRow(row)
	if gerr != nil {
		s.logger.WarnContext(ctx, "attachments: lazy thumbnail generation failed",
			"client_file_id", clientFileID, "error", gerr)
		return "", ErrThumbUnavailable
	}
	_, _ = s.st.Bun().ExecContext(context.WithoutCancel(ctx),
		`UPDATE gateway_attachments SET thumb_path = ?, updated_at_ms = ? WHERE client_file_id = ?`,
		rel, s.nowMs(), clientFileID)
	s.touchAccess(ctx, clientFileID)
	abs, aerr := s.thumbAbsPath(rel)
	if aerr != nil {
		return "", ErrThumbUnavailable
	}
	return abs, nil
}

// OriginalForPrincipal returns the attachment row and absolute path of its
// committed local original after access control.
func (s *Service) OriginalForPrincipal(ctx context.Context, p tenancy.Principal, clientFileID string) (*Attachment, string, error) {
	row, err := s.getAttachmentChecked(ctx, p, clientFileID)
	if err != nil {
		return nil, "", err
	}
	abs, err := s.originalAbsPath(row)
	if err != nil {
		return nil, "", ErrLocalOriginalGone
	}
	if _, serr := os.Stat(abs); serr != nil {
		return nil, "", ErrLocalOriginalGone
	}
	s.touchAccess(ctx, clientFileID)
	return row, abs, nil
}
