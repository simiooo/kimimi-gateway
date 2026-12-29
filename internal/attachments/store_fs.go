package attachments

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

// keyedMutex serializes work per client_file_id (per-file single-flight) while
// letting distinct files proceed in parallel. Entries are reference-counted
// and removed when the last waiter leaves so the map does not grow unbounded.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedEntry
}

type keyedEntry struct {
	mu   sync.Mutex
	refs int
}

func newKeyedMutex() *keyedMutex {
	return &keyedMutex{locks: make(map[string]*keyedEntry)}
}

// Lock acquires the mutex for key and returns an idempotent unlock function.
func (k *keyedMutex) Lock(key string) func() {
	k.mu.Lock()
	e, ok := k.locks[key]
	if !ok {
		e = &keyedEntry{}
		k.locks[key] = e
	}
	e.refs++
	k.mu.Unlock()

	e.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			e.mu.Unlock()
			k.mu.Lock()
			e.refs--
			if e.refs == 0 {
				delete(k.locks, key)
			}
			k.mu.Unlock()
		})
	}
}

// UploadRequest is the input to Service.Upload.
//
// Upload-Offset semantics (docs/PLAN.md §22.5(B), §4.3):
//   - UploadOffset == nil (header absent): full upload starting at offset 0.
//     If a complete row already exists (ready_local/ready_upstream/transferring)
//     and the body has identical size + sha256, the existing state is returned
//     without rewriting disk or re-enqueueing a transfer. If the row is still
//     receiving (or failed) with partial bytes, the local file and DB offset
//     are reset to 0 and overwritten from scratch.
//   - UploadOffset != nil: resumable append. The header MUST equal the committed
//     DB offset; a smaller or larger value returns OffsetMismatchError carrying
//     the authoritative current offset (HTTP 409 code 42014). A completed row
//     with offset 0 (concurrent duplicate full upload) or offset == size with
//     the same content is treated idempotently.
//
// Completion rule: when ExpectedSize (Upload-Length / expected_size) is known,
// the upload becomes ready_local only once the committed offset reaches it;
// EOF earlier leaves the row receiving for resumption. Without ExpectedSize,
// EOF of the request body completes the upload.
type UploadRequest struct {
	ClientFileID string
	Principal    tenancy.Principal

	FileName     string
	MimeType     string
	CustomName   *string
	SessionID    *string
	ScopeKey     *string
	Kind         string
	ExpectedSize *int64

	ContentLength int64 // request body length; -1 when unknown (chunked)
	ContentSHA256 string
	UploadOffset  *int64 // nil when the Upload-Offset header was absent

	Body io.Reader
}

var errCASConflict = errors.New("attachments: upload offset CAS conflict")

func nullableString(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func nullableInt64(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func detectMime(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	if len(data) > 512 {
		data = data[:512]
	}
	return http.DetectContentType(data)
}

// matchComplete streams body to verify it equals an existing complete row
// (same size and sha256). The body is discarded afterwards.
func (s *Service) matchComplete(row *Attachment, body io.Reader, allowEmpty bool) (bool, error) {
	if row.SHA256 == nil || strings.TrimSpace(*row.SHA256) == "" {
		return false, nil
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(body, row.Size+1))
	if err != nil {
		return false, err
	}
	if n == 0 && allowEmpty {
		return true, nil
	}
	if n != row.Size {
		return false, nil
	}
	got := hex.EncodeToString(h.Sum(nil))
	return strings.EqualFold(got, *row.SHA256), nil
}

// Upload streams a request body into the Gateway-local persistent copy.
//
// Disk/DB consistency: bytes are written at the file offset recorded in the DB
// (only after fsync is the DB offset advanced via a CAS `WHERE size = old`).
// Reads always use io.LimitReader up to the committed `size`, and every new
// request truncates any uncommitted tail back to the committed offset before
// appending, so a failed/crashed request can never leak uncommitted bytes to
// upstream transfer or downloads.
func (s *Service) Upload(ctx context.Context, req UploadRequest) (*Attachment, error) {
	if err := ValidateClientFileID(req.ClientFileID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Principal.UserID) == "" {
		return nil, &ValidationError{Reason: "USER_REQUIRED", Message: "authenticated user is required"}
	}
	if req.Body == nil {
		req.Body = bytes.NewReader(nil)
	}
	if req.ExpectedSize != nil && *req.ExpectedSize <= 0 {
		return nil, &ValidationError{Reason: "INVALID_EXPECTED_SIZE", Message: "expected_size must be positive"}
	}
	if req.ExpectedSize != nil && *req.ExpectedSize > s.maxBytes {
		return nil, &UploadTooLargeError{MaxBytes: s.maxBytes}
	}
	if req.UploadOffset != nil && *req.UploadOffset < 0 {
		return nil, &ValidationError{Reason: "INVALID_UPLOAD_OFFSET", Message: "Upload-Offset must be non-negative"}
	}
	headerOffset := req.UploadOffset != nil
	preOffset := int64(0)
	if headerOffset {
		preOffset = *req.UploadOffset
	}
	if req.ContentLength > 0 && preOffset+req.ContentLength > s.maxBytes {
		return nil, &UploadTooLargeError{MaxBytes: s.maxBytes}
	}

	unlock := s.locks.Lock(req.ClientFileID)
	defer unlock()

	row, err := s.getAttachment(ctx, req.ClientFileID)
	exists := err == nil
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	if exists && row.UserID != req.Principal.UserID && !req.Principal.IsAdmin() {
		return nil, ErrForbidden
	}

	dbOffset := int64(0)
	if exists {
		dbOffset = row.Size
	}
	completeState := exists && (row.UploadState == StateReadyLocal ||
		row.UploadState == StateReadyUpstream ||
		row.UploadState == StateTransferring)

	// Completed row: idempotent or offset-conflict handling.
	if completeState {
		if !headerOffset {
			if req.ContentLength >= 0 && req.ContentLength != row.Size && req.ContentLength != 0 {
				return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: row.Size, Reason: "CONTENT_LENGTH_MISMATCH"}
			}
			matched, merr := s.matchComplete(row, req.Body, req.ContentLength == 0)
			if merr != nil {
				return nil, fmt.Errorf("attachments: read body: %w", merr)
			}
			if !matched {
				return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: row.Size, Reason: "CONTENT_MISMATCH"}
			}
			s.touchAccess(ctx, req.ClientFileID)
			return row, nil
		}
		ho := *req.UploadOffset
		if ho != 0 && ho != dbOffset {
			return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: dbOffset, Reason: "UPLOAD_OFFSET_MISMATCH"}
		}
		allowEmpty := ho == dbOffset
		matched, merr := s.matchComplete(row, req.Body, allowEmpty)
		if merr != nil {
			return nil, fmt.Errorf("attachments: read body: %w", merr)
		}
		if !matched {
			return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: dbOffset, Reason: "CONTENT_MISMATCH"}
		}
		s.touchAccess(ctx, req.ClientFileID)
		return row, nil
	}

	// Not complete: establish start offset and reset semantics.
	var startOffset int64
	needReset := false
	if headerOffset {
		ho := *req.UploadOffset
		if !exists {
			if ho != 0 {
				return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: 0, Reason: "UPLOAD_OFFSET_MISMATCH"}
			}
			startOffset = 0
		} else {
			if ho != dbOffset {
				return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: dbOffset, Reason: "UPLOAD_OFFSET_MISMATCH"}
			}
			startOffset = dbOffset
		}
	} else {
		if exists && dbOffset > 0 {
			// Header absent on a partial/failed row: overwrite from 0.
			needReset = true
		}
		startOffset = 0
	}

	expectedFinal := req.ExpectedSize
	if expectedFinal == nil && exists && !needReset {
		expectedFinal = row.ExpectedSize
	}
	if expectedFinal != nil && startOffset > *expectedFinal {
		return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: dbOffset, Reason: "OFFSET_BEYOND_EXPECTED"}
	}
	if expectedFinal != nil && *expectedFinal > s.maxBytes {
		return nil, &UploadTooLargeError{MaxBytes: s.maxBytes}
	}
	if startOffset > s.maxBytes {
		return nil, &UploadTooLargeError{MaxBytes: s.maxBytes}
	}

	// Merge metadata: request values override existing row values.
	fileNameFinal := ""
	var customNameFinal, sessionFinal, scopeFinal *string
	mimeFinal := ""
	kindFinal := ""
	if exists {
		fileNameFinal = row.FileName
		customNameFinal = row.CustomName
		sessionFinal = row.SessionID
		scopeFinal = row.ScopeKey
		mimeFinal = row.MimeType
		kindFinal = row.Kind
	}
	if req.FileName != "" {
		fileNameFinal = req.FileName
	}
	if fileNameFinal == "" {
		fileNameFinal = "upload_" + req.ClientFileID
	}
	if req.CustomName != nil {
		if strings.TrimSpace(*req.CustomName) == "" {
			customNameFinal = nil
		} else {
			v := *req.CustomName
			customNameFinal = &v
		}
	}
	if req.SessionID != nil {
		if strings.TrimSpace(*req.SessionID) == "" {
			sessionFinal = nil
		} else {
			v := *req.SessionID
			sessionFinal = &v
		}
	}
	if req.ScopeKey != nil {
		if strings.TrimSpace(*req.ScopeKey) == "" {
			scopeFinal = nil
		} else {
			v := *req.ScopeKey
			scopeFinal = &v
		}
	}
	if req.MimeType != "" {
		mimeFinal = req.MimeType
	}
	if mimeFinal == "" {
		mimeFinal = "application/octet-stream"
	}
	if req.Kind != "" {
		switch req.Kind {
		case KindImage, KindVideo, KindFile:
			kindFinal = req.Kind
		default:
			return nil, &ValidationError{Reason: "INVALID_KIND", Message: "kind must be image, video or file"}
		}
	}
	if kindFinal == "" {
		kindFinal = inferKind(mimeFinal, fileNameFinal)
	}

	now := s.nowMs()
	relBlob := s.relBlobPath(req.ClientFileID)
	dir := filepath.Join(s.dataDir, "attachments", req.ClientFileID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("attachments: create attachment dir: %w", err)
	}
	blobAbs := filepath.Join(dir, "blob.bin")

	if !exists {
		_, ierr := s.st.Bun().ExecContext(ctx,
			`INSERT INTO gateway_attachments (client_file_id, user_id, session_id, scope_key,
				file_name, custom_name, mime_type, kind, size, expected_size, sha256,
				upload_state, upload_epoch, original_path, last_access_at_ms, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, NULL, ?, 1, ?, ?, ?, ?)`,
			req.ClientFileID, req.Principal.UserID, nullableString(sessionFinal), nullableString(scopeFinal),
			fileNameFinal, nullableString(customNameFinal), mimeFinal, kindFinal,
			nullableInt64(expectedFinal), StateReceiving, relBlob, now, now, now)
		if ierr != nil {
			return nil, fmt.Errorf("attachments: insert row: %w", ierr)
		}
	} else if needReset {
		res, uerr := s.st.Bun().ExecContext(ctx,
			`UPDATE gateway_attachments SET size = 0, expected_size = ?, sha256 = NULL,
				upload_state = ?, file_name = ?, custom_name = ?, session_id = ?, scope_key = ?,
				mime_type = ?, kind = ?, error_code = NULL, error_msg = NULL,
				updated_at_ms = ?, last_access_at_ms = ?
			 WHERE client_file_id = ? AND size = ?`,
			nullableInt64(expectedFinal), StateReceiving, fileNameFinal, nullableString(customNameFinal),
			nullableString(sessionFinal), nullableString(scopeFinal), mimeFinal, kindFinal,
			now, now, req.ClientFileID, dbOffset)
		if uerr != nil {
			return nil, fmt.Errorf("attachments: reset row: %w", uerr)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			latest, lerr := s.getAttachment(ctx, req.ClientFileID)
			if lerr != nil {
				return nil, lerr
			}
			return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: latest.Size, Reason: "CONCURRENT_UPDATE"}
		}
	}

	f, err := os.OpenFile(blobAbs, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("attachments: open blob: %w", err)
	}
	fileOpen := true
	defer func() {
		if fileOpen && f != nil {
			_ = f.Close()
		}
	}()
	// Truncate to the committed offset: removes any uncommitted tail left by an
	// interrupted earlier request (DB offset is authoritative).
	if err := f.Truncate(startOffset); err != nil {
		return nil, fmt.Errorf("attachments: truncate blob: %w", err)
	}
	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("attachments: seek blob: %w", err)
	}

	current := startOffset
	sniffNeeded := req.MimeType == "" && (mimeFinal == "" || mimeFinal == "application/octet-stream")
	sniffDone := !sniffNeeded
	detectedMime := ""
	var pending []byte
	buf := make([]byte, 32*1024)

	writeData := func(data []byte) error {
		if len(data) == 0 {
			return nil
		}
		if int64(len(data)) > s.maxBytes-current {
			_ = f.Truncate(startOffset)
			return &UploadTooLargeError{MaxBytes: s.maxBytes}
		}
		if _, werr := f.Write(data); werr != nil {
			_ = f.Truncate(startOffset)
			return fmt.Errorf("attachments: write blob: %w", werr)
		}
		current += int64(len(data))
		return nil
	}

	var readErr error
	for {
		n, er := req.Body.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if !sniffDone {
				pending = append(pending, chunk...)
				if len(pending) >= 512 || er != nil {
					detectedMime = detectMime(pending)
					if werr := writeData(pending); werr != nil {
						return nil, werr
					}
					pending = nil
					sniffDone = true
				}
			} else if werr := writeData(chunk); werr != nil {
				return nil, werr
			}
		}
		if er != nil {
			readErr = er
			break
		}
	}
	if len(pending) > 0 {
		detectedMime = detectMime(pending)
		if werr := writeData(pending); werr != nil {
			return nil, werr
		}
		pending = nil
	}
	if sniffNeeded && detectedMime != "" {
		mimeFinal = detectedMime
	}
	if req.Kind == "" {
		kindFinal = inferKind(mimeFinal, fileNameFinal)
	}
	if err := f.Sync(); err != nil {
		return nil, fmt.Errorf("attachments: sync blob: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("attachments: close blob: %w", err)
	}
	fileOpen = false

	if readErr != nil && !errors.Is(readErr, io.EOF) {
		// Request aborted mid-stream: discard bytes from this request; DB
		// offset stays at startOffset (already committed earlier).
		_ = os.Truncate(blobAbs, startOffset)
		return nil, fmt.Errorf("attachments: read request body: %w", readErr)
	}

	if expectedFinal != nil && current > *expectedFinal {
		_ = os.Truncate(blobAbs, startOffset)
		return nil, &ValidationError{Reason: "EXCEEDS_EXPECTED_SIZE", Message: "upload body exceeds declared expected size"}
	}

	complete := true
	if expectedFinal != nil {
		complete = current == *expectedFinal
	}

	var shaHex *string
	if complete {
		sum, herr := sha256FilePrefix(blobAbs, current)
		if herr != nil {
			return nil, herr
		}
		if want := strings.TrimSpace(req.ContentSHA256); want != "" && !strings.EqualFold(want, sum) {
			_ = os.Truncate(blobAbs, 0)
			resetNow := s.nowMs()
			_, _ = s.st.Bun().ExecContext(context.WithoutCancel(ctx),
				`UPDATE gateway_attachments SET size = 0, sha256 = NULL, upload_state = ?,
					error_code = ?, error_msg = ?, updated_at_ms = ? WHERE client_file_id = ?`,
				StateReceiving, CodeValidationFailed, "content sha256 mismatch", resetNow, req.ClientFileID)
			return nil, &ChecksumMismatchError{Expected: want, Actual: sum}
		}
		shaHex = &sum
	}

	finalState := StateReceiving
	if complete {
		finalState = StateReadyLocal
	}
	epoch := int64(1)
	if exists {
		epoch = row.UploadEpoch
	}
	finalNow := s.nowMs()
	var updated *Attachment
	err = s.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		res, uerr := tx.ExecContext(ctx,
			`UPDATE gateway_attachments SET size = ?, expected_size = ?, sha256 = ?,
				mime_type = ?, kind = ?, file_name = ?, custom_name = ?, session_id = ?, scope_key = ?,
				upload_state = ?, error_code = NULL, error_msg = NULL,
				updated_at_ms = ?, last_access_at_ms = ?
			 WHERE client_file_id = ? AND size = ?`,
			current, nullableInt64(expectedFinal), nullableString(shaHex),
			mimeFinal, kindFinal, fileNameFinal, nullableString(customNameFinal), nullableString(sessionFinal),
			nullableString(scopeFinal), finalState, finalNow, finalNow,
			req.ClientFileID, startOffset)
		if uerr != nil {
			return uerr
		}
		if n, rerr := res.RowsAffected(); rerr != nil {
			return rerr
		} else if n == 0 {
			return errCASConflict
		}
		if complete {
			if rc := s.riverClient(); rc != nil {
				if _, ierr := jobs.InsertAttachmentRiverTx(ctx, rc, tx.Tx, jobs.AttachmentUploadArgs{
					ClientFileID: req.ClientFileID,
					UploadEpoch:  epoch,
					Reason:       "upload",
				}); ierr != nil {
					return ierr
				}
			}
		}
		row2, serr := scanAttachment(tx.QueryRowContext(ctx,
			`SELECT `+attachmentColumns+` FROM gateway_attachments WHERE client_file_id = ?`, req.ClientFileID))
		if serr != nil {
			return serr
		}
		updated = row2
		return nil
	})
	if errors.Is(err, errCASConflict) {
		latest, lerr := s.getAttachment(context.WithoutCancel(ctx), req.ClientFileID)
		if lerr == nil {
			_ = os.Truncate(blobAbs, latest.Size)
			return nil, &OffsetMismatchError{ClientFileID: req.ClientFileID, CurrentOffset: latest.Size, Reason: "CONCURRENT_UPDATE"}
		}
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("attachments: commit upload: %w", err)
	}
	return updated, nil
}

func sha256FilePrefix(path string, limit int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("attachments: open blob for hash: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, io.LimitReader(f, limit)); err != nil {
		return "", fmt.Errorf("attachments: hash blob: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
