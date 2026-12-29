// Package attachments implements Gateway-side attachment storage and media
// handling (docs/PLAN.md §6.4(D)(G), §17.3(C), §22.5(B), §22.8, §22.17(D)):
//
//   - streaming PUT uploads into a Gateway-local persistent copy keyed by the
//     client-generated ULID client_file_id, with Upload-Offset resumable appends,
//     per-client single-flight locking, CAS-guarded DB offsets, sha256 integrity
//     and the default 200 MiB per-file limit (HTTP 413 code 42008);
//   - asynchronous River transfer of the local original to upstream POST
//     /api/v1/files (multipart streaming, never buffered in memory) and JPEG
//     thumbnail generation with disintegration/imaging;
//   - expiry-aware re-transfer (fresh upstream file_id + alias table so old
//     prompt body file_id values still resolve to the local original);
//   - implementations of collab.AttachmentResolver, delivery.AttachmentRefresher
//     and delivery.AttachmentReuploader;
//   - HTTP handlers for /api/v1/attachments/{client_file_id}[/thumb|/raw].
package attachments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

// Upload states persisted in gateway_attachments.upload_state.
const (
	StateReceiving     = "receiving"
	StateReadyLocal    = "ready_local"
	StateTransferring  = "transferring"
	StateReadyUpstream = "ready_upstream"
	StateFailed        = "failed"
)

// Attachment kinds stored in gateway_attachments.kind.
const (
	KindImage = "image"
	KindVideo = "video"
	KindFile  = "file"
)

// Gateway error codes used by this package. 42008/42010 are frozen contract
// codes (protocol/errors.go); CodeUploadOffsetMismatch (42014) is a package
// local code for resumable-upload offset conflicts (deliberately not the
// upstream 40901 SESSION_BUSY code). CodeAttachmentNotFound mirrors the
// upstream FILE_NOT_FOUND code used for thumb/raw lookups.
const (
	CodeUploadOffsetMismatch = 42014
	CodeValidationFailed     = 40001
	CodeUnauthorized         = 40101
	CodeAttachmentNotFound   = 40404
	CodeInternalError        = 50001
	CodeHostUnavailable      = 50005
)

// Defaults (docs/PLAN.md §22.8).
const (
	DefaultMaxUploadBytes    int64 = 200 << 20 // 200 MiB per file
	DefaultUpstreamFileTTL         = 24 * time.Hour
	DefaultTransferTimeout         = 10 * time.Minute
	DefaultExpiryThreshold         = 5 * time.Minute
	DefaultThumbMaxDimension       = 512
	DefaultThumbMaxPixels    int64 = 80_000_000
	DefaultThumbQuality            = 80
)

// Sentinel errors.
var (
	ErrNotFound              = errors.New("attachments: attachment not found")
	ErrInvalidClientID       = errors.New("attachments: invalid client_file_id")
	ErrForbidden             = errors.New("attachments: forbidden")
	ErrThumbUnavailable      = errors.New("attachments: thumbnail unavailable")
	ErrLocalOriginalGone     = errors.New("attachments: local original missing")
	ErrUpstreamNotConfigured = errors.New("attachments: upstream file client not configured")
)

// UploadTooLargeError is returned when a streaming upload would exceed
// MaxUploadBytes; handlers map it to HTTP 413 + code 42008.
type UploadTooLargeError struct {
	MaxBytes int64
}

func (e *UploadTooLargeError) Error() string {
	return fmt.Sprintf("attachments: upload exceeds max size of %d bytes", e.MaxBytes)
}

// OffsetMismatchError is returned when Upload-Offset does not match the
// committed DB offset. It carries the authoritative current offset so the
// client can align (HTTP 409 + code 42014, data.upload_offset).
type OffsetMismatchError struct {
	ClientFileID  string
	CurrentOffset int64
	Reason        string
}

func (e *OffsetMismatchError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("attachments: upload offset mismatch (current=%d, reason=%s)", e.CurrentOffset, e.Reason)
	}
	return fmt.Sprintf("attachments: upload offset mismatch (current=%d)", e.CurrentOffset)
}

// ChecksumMismatchError is returned when the optional X-Content-SHA256 header
// disagrees with the content actually received. The partial file is truncated
// back to zero and the row is reset to receiving so the client can retry.
type ChecksumMismatchError struct {
	Expected string
	Actual   string
}

func (e *ChecksumMismatchError) Error() string {
	return "attachments: content sha256 mismatch"
}

// ValidationError is a safe 400-class input error.
type ValidationError struct {
	Reason  string
	Message string
}

func (e *ValidationError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "attachments: validation failed: " + e.Reason
}

// NonRetryableError marks an upstream failure that must not be retried by
// River (worker returns river.JobCancel for it).
type NonRetryableError struct {
	Code int
	Msg  string
	Err  error
}

func (e *NonRetryableError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("attachments: non-retryable error: %v", e.Err)
	}
	return fmt.Sprintf("attachments: non-retryable error: %s", e.Msg)
}

func (e *NonRetryableError) Unwrap() error { return e.Err }

// Attachment mirrors one gateway_attachments row.
type Attachment struct {
	ClientFileID   string
	UserID         string
	SessionID      *string
	ScopeKey       *string
	FileName       string
	CustomName     *string
	MimeType       string
	Kind           string
	Size           int64 // committed bytes on disk (upload offset)
	ExpectedSize   *int64
	SHA256         *string
	UploadState    string
	UploadEpoch    int64
	UpstreamFileID *string
	UpstreamURL    *string
	ExpiresAtMs    *int64
	ThumbPath      *string
	OriginalPath   string // relative to dataDir
	ErrorCode      *int
	ErrorMsg       *string
	LastAccessAtMs int64
	CreatedAtMs    int64
	UpdatedAtMs    int64
}

// DisplayName returns custom_name when non-empty, otherwise file_name.
func (a *Attachment) DisplayName() string {
	if a == nil {
		return ""
	}
	if a.CustomName != nil && strings.TrimSpace(*a.CustomName) != "" {
		return *a.CustomName
	}
	return a.FileName
}

// Config configures a Service. Zero values fall back to package defaults.
type Config struct {
	DataDir           string
	MaxUploadBytes    int64
	UpstreamFileTTL   time.Duration
	TransferTimeout   time.Duration
	ExpiryThreshold   time.Duration
	ThumbMaxDimension int
	ThumbMaxPixels    int64
	Now               func() time.Time
	Logger            *slog.Logger
	RiverClient       *river.Client[*sql.Tx]

	// Upstream overrides the HTTP upstream file client (tests inject a fake).
	Upstream UpstreamFileClient
	// UpstreamBaseURL + Tokens build the default HTTPUpstreamFileClient.
	UpstreamBaseURL string
	Tokens          upstream.TokenProvider
	// HTTPClient overrides the HTTP client used by the built-in upstream client.
	HTTPClient *http.Client

	// SessionAccessChecker optionally extends read access to session members
	// for attachments bound to a formal session. When nil only the uploader
	// and Gateway admins may read (minimum privilege default).
	SessionAccessChecker func(ctx context.Context, p tenancy.Principal, sessionID string) bool
}

const attachmentColumns = `client_file_id, user_id, session_id, scope_key, file_name,
	custom_name, mime_type, kind, size, expected_size, sha256, upload_state,
	upload_epoch, upstream_file_id, upstream_url, expires_at_ms, thumb_path,
	original_path, error_code, error_msg, last_access_at_ms, created_at_ms,
	updated_at_ms`

// Service owns attachment disk storage, DB state, thumbnails and upstream
// transfer.
type Service struct {
	st              *store.Store
	dataDir         string
	maxBytes        int64
	ttl             time.Duration
	timeout         time.Duration
	expiryThreshold time.Duration
	thumbDim        int
	thumbMaxPixels  int64
	now             func() time.Time
	logger          *slog.Logger

	upstream     UpstreamFileClient
	ownsHTTP     bool
	sessionCheck func(ctx context.Context, p tenancy.Principal, sessionID string) bool

	locks *keyedMutex

	riverMu sync.RWMutex
	river   *river.Client[*sql.Tx]

	closeOnce sync.Once
}

// NewService constructs a Service over the shared Store and DataDir.
func NewService(st *store.Store, cfg Config) (*Service, error) {
	if st == nil {
		return nil, errors.New("attachments: nil store")
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, errors.New("attachments: DataDir is required")
	}
	dataDir := filepath.Clean(cfg.DataDir)
	if err := os.MkdirAll(filepath.Join(dataDir, "attachments"), 0o700); err != nil {
		return nil, fmt.Errorf("attachments: create data dir: %w", err)
	}
	s := &Service{
		st:              st,
		dataDir:         dataDir,
		maxBytes:        cfg.MaxUploadBytes,
		ttl:             cfg.UpstreamFileTTL,
		timeout:         cfg.TransferTimeout,
		expiryThreshold: cfg.ExpiryThreshold,
		thumbDim:        cfg.ThumbMaxDimension,
		thumbMaxPixels:  cfg.ThumbMaxPixels,
		now:             cfg.Now,
		logger:          cfg.Logger,
		upstream:        cfg.Upstream,
		sessionCheck:    cfg.SessionAccessChecker,
		locks:           newKeyedMutex(),
		river:           cfg.RiverClient,
	}
	if s.maxBytes <= 0 {
		s.maxBytes = DefaultMaxUploadBytes
	}
	if s.ttl <= 0 {
		s.ttl = DefaultUpstreamFileTTL
	}
	if s.timeout <= 0 {
		s.timeout = DefaultTransferTimeout
	}
	if s.expiryThreshold <= 0 {
		s.expiryThreshold = DefaultExpiryThreshold
	}
	if s.thumbDim <= 0 {
		s.thumbDim = DefaultThumbMaxDimension
	}
	if s.thumbMaxPixels <= 0 {
		s.thumbMaxPixels = DefaultThumbMaxPixels
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.upstream == nil && strings.TrimSpace(cfg.UpstreamBaseURL) != "" && cfg.Tokens != nil {
		hc := cfg.HTTPClient
		if hc == nil {
			hc = &http.Client{
				Timeout: s.timeout,
				Transport: &http.Transport{
					Proxy:               nil,
					MaxIdleConnsPerHost: 16,
				},
			}
			s.ownsHTTP = true
		}
		s.upstream = NewUpstreamFileClient(cfg.UpstreamBaseURL, cfg.Tokens, hc)
	}
	return s, nil
}

// Close releases idle HTTP connections owned by the built-in upstream client.
func (s *Service) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		if s.ownsHTTP {
			if hc, ok := s.upstream.(*HTTPUpstreamFileClient); ok && hc != nil {
				hc.Close()
			}
		}
	})
}

// SetRiverClient attaches (or detaches) the River client used to enqueue
// attachment_upload jobs from completed uploads and re-transfers.
func (s *Service) SetRiverClient(client *river.Client[*sql.Tx]) {
	s.riverMu.Lock()
	s.river = client
	s.riverMu.Unlock()
}

func (s *Service) riverClient() *river.Client[*sql.Tx] {
	s.riverMu.RLock()
	defer s.riverMu.RUnlock()
	return s.river
}

// SetUpstream overrides the upstream file client (tests / late wiring).
func (s *Service) SetUpstream(up UpstreamFileClient) {
	if s == nil {
		return
	}
	s.upstream = up
}

// Store returns the underlying store (tests).
func (s *Service) Store() *store.Store { return s.st }

// DataDir returns the attachment data root directory.
func (s *Service) DataDir() string { return s.dataDir }

// MaxUploadBytes returns the effective single-file upload limit.
func (s *Service) MaxUploadBytes() int64 { return s.maxBytes }

// UpstreamFileTTL returns the effective upstream expires_in_sec TTL.
func (s *Service) UpstreamFileTTL() time.Duration { return s.ttl }

func (s *Service) nowMs() int64 { return s.now().UnixMilli() }

func (s *Service) relBlobPath(id string) string {
	return path.Join("attachments", id, "blob.bin")
}

func (s *Service) relThumbPath(id string) string {
	return path.Join("attachments", id, "thumb.jpg")
}

// resolveRelPath joins a DB-stored relative path under dataDir and refuses any
// path that escapes dataDir (defense in depth against tampered rows).
func (s *Service) resolveRelPath(rel string) (string, error) {
	if rel == "" || filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") {
		return "", fmt.Errorf("attachments: invalid relative path %q", rel)
	}
	clean := filepath.Clean(filepath.FromSlash(rel))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("attachments: path escapes data dir")
	}
	base := filepath.Clean(s.dataDir)
	full := filepath.Join(base, clean)
	relToBase, err := filepath.Rel(base, full)
	if err != nil || relToBase == ".." || strings.HasPrefix(relToBase, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("attachments: path escapes data dir")
	}
	return full, nil
}

func (s *Service) originalAbsPath(row *Attachment) (string, error) {
	return s.resolveRelPath(row.OriginalPath)
}

func (s *Service) thumbAbsPath(rel string) (string, error) {
	return s.resolveRelPath(rel)
}

// scanAttachment scans one row from the shared column order.
func scanAttachment(scanner interface{ Scan(dest ...any) error }) (*Attachment, error) {
	var a Attachment
	var sessionID, scopeKey, customName, sha256Hex, upstreamID, upstreamURL, thumbPath, errMsg sql.NullString
	var expectedSize, expiresAt, errorCode sql.NullInt64
	if err := scanner.Scan(
		&a.ClientFileID,
		&a.UserID,
		&sessionID,
		&scopeKey,
		&a.FileName,
		&customName,
		&a.MimeType,
		&a.Kind,
		&a.Size,
		&expectedSize,
		&sha256Hex,
		&a.UploadState,
		&a.UploadEpoch,
		&upstreamID,
		&upstreamURL,
		&expiresAt,
		&thumbPath,
		&a.OriginalPath,
		&errorCode,
		&errMsg,
		&a.LastAccessAtMs,
		&a.CreatedAtMs,
		&a.UpdatedAtMs,
	); err != nil {
		return nil, err
	}
	a.SessionID = nullStringPtr(sessionID)
	a.ScopeKey = nullStringPtr(scopeKey)
	a.CustomName = nullStringPtr(customName)
	a.SHA256 = nullStringPtr(sha256Hex)
	a.UpstreamFileID = nullStringPtr(upstreamID)
	a.UpstreamURL = nullStringPtr(upstreamURL)
	a.ThumbPath = nullStringPtr(thumbPath)
	a.ErrorMsg = nullStringPtr(errMsg)
	a.ExpectedSize = nullInt64Ptr(expectedSize)
	a.ExpiresAtMs = nullInt64Ptr(expiresAt)
	if errorCode.Valid {
		v := int(errorCode.Int64)
		a.ErrorCode = &v
	}
	return &a, nil
}

func nullStringPtr(ns sql.NullString) *string {
	if !ns.Valid {
		return nil
	}
	v := ns.String
	return &v
}

func nullInt64Ptr(ni sql.NullInt64) *int64 {
	if !ni.Valid {
		return nil
	}
	v := ni.Int64
	return &v
}

func (s *Service) getAttachment(ctx context.Context, clientFileID string) (*Attachment, error) {
	row, err := scanAttachment(s.st.Bun().QueryRowContext(ctx,
		`SELECT `+attachmentColumns+` FROM gateway_attachments WHERE client_file_id = ?`, clientFileID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("attachments: load row: %w", err)
	}
	return row, nil
}

// GetByID loads the attachment row without access checks (internal/tests).
func (s *Service) GetByID(ctx context.Context, clientFileID string) (*Attachment, error) {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return nil, err
	}
	return s.getAttachment(ctx, clientFileID)
}

func (s *Service) touchAccess(ctx context.Context, clientFileID string) {
	_, _ = s.st.Bun().ExecContext(context.WithoutCancel(ctx),
		`UPDATE gateway_attachments SET last_access_at_ms = ? WHERE client_file_id = ?`,
		s.nowMs(), clientFileID)
}

// CanAccess reports whether principal p may read/operate the attachment.
// Default policy (minimum privilege): only the uploader or a Gateway admin.
// When SessionAccessChecker is configured and the attachment is bound to a
// session, the checker may additionally allow session members.
func (s *Service) CanAccess(ctx context.Context, p tenancy.Principal, clientFileID string) (bool, error) {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return false, err
	}
	row, err := s.getAttachment(ctx, clientFileID)
	if err != nil {
		return false, err
	}
	if p.IsAdmin() {
		return true, nil
	}
	if row.UserID != "" && row.UserID == p.UserID {
		return true, nil
	}
	if s.sessionCheck != nil && row.SessionID != nil && strings.TrimSpace(*row.SessionID) != "" {
		if s.sessionCheck(ctx, p, *row.SessionID) {
			return true, nil
		}
	}
	return false, nil
}

// GetForPrincipal loads an attachment after access control (read path).
func (s *Service) GetForPrincipal(ctx context.Context, p tenancy.Principal, clientFileID string) (*Attachment, error) {
	row, err := s.getAttachmentChecked(ctx, p, clientFileID)
	if err != nil {
		return nil, err
	}
	s.touchAccess(ctx, clientFileID)
	return row, nil
}

func (s *Service) getAttachmentChecked(ctx context.Context, p tenancy.Principal, clientFileID string) (*Attachment, error) {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return nil, err
	}
	row, err := s.getAttachment(ctx, clientFileID)
	if err != nil {
		return nil, err
	}
	if p.IsAdmin() || (row.UserID != "" && row.UserID == p.UserID) {
		return row, nil
	}
	if s.sessionCheck != nil && row.SessionID != nil && strings.TrimSpace(*row.SessionID) != "" {
		if s.sessionCheck(ctx, p, *row.SessionID) {
			return row, nil
		}
	}
	return nil, ErrForbidden
}

// IsExpiring reports whether row.expires_at_ms is within the expiry threshold
// (default ≤ 5 minutes) or already in the past. A nil expires_at_ms means the
// upstream file has no expiry metadata and is treated as not expiring.
func (s *Service) IsExpiring(row *Attachment, now time.Time) bool {
	if row == nil || row.ExpiresAtMs == nil {
		return false
	}
	return *row.ExpiresAtMs <= now.Add(s.expiryThreshold).UnixMilli()
}

// inferKind maps a mime type / filename extension to image|video|file.
func inferKind(mimeType, fileName string) string {
	mt := strings.ToLower(strings.TrimSpace(mimeType))
	if i := strings.IndexByte(mt, ';'); i >= 0 {
		mt = strings.TrimSpace(mt[:i])
	}
	switch {
	case strings.HasPrefix(mt, "image/"):
		return KindImage
	case strings.HasPrefix(mt, "video/"):
		return KindVideo
	}
	ext := strings.ToLower(strings.TrimPrefix(path.Ext(fileName), "."))
	switch ext {
	case "png", "jpg", "jpeg", "gif", "webp", "bmp", "svg", "heic", "heif", "avif", "ico", "tif", "tiff":
		return KindImage
	case "mp4", "mov", "webm", "mkv", "avi", "m4v":
		return KindVideo
	}
	return KindFile
}

var clientFileIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidateClientFileID enforces the strict whitelist for client_file_id used
// as a filesystem path component: [A-Za-z0-9_-]{1,64}. Anything containing
// path separators, dots, spaces or overlong values is rejected (prevents
// "../../" path traversal and directory escape).
func ValidateClientFileID(id string) error {
	if !clientFileIDRe.MatchString(id) {
		return ErrInvalidClientID
	}
	return nil
}
