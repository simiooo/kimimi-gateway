package attachments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// Handler serves attachment REST endpoints.
type Handler struct {
	svc         *Service
	userFromReq func(r *http.Request) (tenancy.Principal, bool)
}

// NewHandler builds an http.Handler that mounts the attachment routes under
// /api/v1:
//
//	PUT /api/v1/attachments/{client_file_id}
//	GET /api/v1/attachments/{client_file_id}
//	GET /api/v1/attachments/{client_file_id}/thumb
//	GET /api/v1/attachments/{client_file_id}/raw
//
// userFromReq extracts the authenticated principal from the request (for
// example wrapping auth.UserFromContext(r.Context())). When nil every request
// is rejected with 401.
func NewHandler(svc *Service, userFromReq func(r *http.Request) (tenancy.Principal, bool)) http.Handler {
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		RegisterRoutes(r, svc, userFromReq)
	})
	return r
}

// RegisterRoutes mounts the attachment routes onto an existing chi.Router
// rooted at /api/v1 (call it inside r.Route("/api/v1", ...)).
func RegisterRoutes(r chi.Router, svc *Service, userFromReq func(r *http.Request) (tenancy.Principal, bool)) {
	h := &Handler{svc: svc, userFromReq: userFromReq}
	r.Put("/attachments/{client_file_id}", h.handlePut)
	r.Get("/attachments/{client_file_id}", h.handleGet)
	r.Get("/attachments/{client_file_id}/thumb", h.handleThumb)
	r.Get("/attachments/{client_file_id}/raw", h.handleRaw)
}

func (h *Handler) requirePrincipal(w http.ResponseWriter, r *http.Request) (tenancy.Principal, bool) {
	if h.userFromReq != nil {
		if p, ok := h.userFromReq(r); ok && strings.TrimSpace(p.UserID) != "" {
			return p, true
		}
	}
	writeEnvelope(w, r, http.StatusUnauthorized, CodeUnauthorized, "unauthorized", nil, nil)
	return tenancy.Principal{}, false
}

func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "client_file_id")
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	req, verr := buildUploadRequest(r, id, p)
	if verr != nil {
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, verr.Error(), nil,
			map[string]any{"reason": verr.Reason})
		return
	}
	row, err := h.svc.Upload(r.Context(), req)
	if err != nil {
		h.handleError(w, r, err)
		return
	}
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", buildAttachmentData(row), nil)
}

func buildUploadRequest(r *http.Request, id string, p tenancy.Principal) (UploadRequest, *ValidationError) {
	q := r.URL.Query()
	req := UploadRequest{
		ClientFileID:  id,
		Principal:     p,
		ContentLength: r.ContentLength,
		Body:          r.Body,
	}
	req.FileName = firstNonEmpty(q.Get("name"), r.Header.Get("X-File-Name"))
	req.MimeType = firstNonEmpty(q.Get("mime_type"), r.Header.Get("X-Mime-Type"))
	req.Kind = firstNonEmpty(q.Get("kind"), r.Header.Get("X-Kind"))
	req.ContentSHA256 = strings.TrimSpace(r.Header.Get("X-Content-SHA256"))

	if v, ok := optionalQueryOrHeader(q, r, "custom_name", "X-Custom-Name"); ok {
		req.CustomName = &v
	}
	if v, ok := optionalQueryOrHeader(q, r, "session_id", "X-Session-ID"); ok {
		req.SessionID = &v
	}
	if v, ok := optionalQueryOrHeader(q, r, "scope_key", "X-Scope-Key"); ok {
		req.ScopeKey = &v
	}

	// Upload-Offset: present vs absent matters for resumable/overwrite rules.
	if vals := r.Header.Values("Upload-Offset"); len(vals) > 0 {
		raw := strings.TrimSpace(vals[0])
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			return req, &ValidationError{Reason: "INVALID_UPLOAD_OFFSET", Message: "Upload-Offset must be a non-negative integer"}
		}
		req.UploadOffset = &v
	}
	// Expected total size: Upload-Length header or expected_size query.
	if raw := strings.TrimSpace(firstNonEmpty(q.Get("expected_size"), r.Header.Get("Upload-Length"))); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v <= 0 {
			return req, &ValidationError{Reason: "INVALID_EXPECTED_SIZE", Message: "expected_size must be a positive integer"}
		}
		req.ExpectedSize = &v
	}
	return req, nil
}

func optionalQueryOrHeader(q map[string][]string, r *http.Request, queryKey, header string) (string, bool) {
	if vals, ok := q[queryKey]; ok {
		v := ""
		if len(vals) > 0 {
			v = vals[0]
		}
		return v, true
	}
	if vals := r.Header.Values(header); len(vals) > 0 {
		return vals[0], true
	}
	return "", false
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "client_file_id")
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	row, err := h.svc.GetForPrincipal(r.Context(), p, id)
	if err != nil {
		h.handleError(w, r, err)
		return
	}
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", buildAttachmentData(row), nil)
}

func (h *Handler) handleThumb(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "client_file_id")
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	abs, err := h.svc.ThumbPathFor(r.Context(), p, id)
	if err != nil {
		h.handleError(w, r, err)
		return
	}
	f, ferr := os.Open(abs)
	if ferr != nil {
		h.handleError(w, r, ErrThumbUnavailable)
		return
	}
	defer f.Close()
	info, serr := f.Stat()
	if serr != nil {
		h.handleError(w, r, ErrThumbUnavailable)
		return
	}
	etag := fmt.Sprintf(`"thumb-%x-%x"`, info.Size(), info.ModTime().UnixNano())
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, max-age=300")
	w.Header().Set("Content-Type", "image/jpeg")
	if ifNoneMatch(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	http.ServeContent(w, r, "thumb.jpg", info.ModTime(), f)
}

func (h *Handler) handleRaw(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "client_file_id")
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	row, abs, err := h.svc.OriginalForPrincipal(r.Context(), p, id)
	if err != nil {
		h.handleError(w, r, err)
		return
	}
	f, ferr := os.Open(abs)
	if ferr != nil {
		h.handleError(w, r, ErrLocalOriginalGone)
		return
	}
	defer f.Close()
	info, serr := f.Stat()
	if serr != nil {
		h.handleError(w, r, ErrLocalOriginalGone)
		return
	}
	etag := ""
	if row.SHA256 != nil && strings.TrimSpace(*row.SHA256) != "" {
		etag = fmt.Sprintf(`"raw-%s"`, strings.TrimSpace(*row.SHA256))
	} else {
		etag = fmt.Sprintf(`"raw-%x-%x"`, row.Size, info.ModTime().UnixNano())
	}
	mimeType := strings.TrimSpace(row.MimeType)
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, max-age=300")
	w.Header().Set("Content-Type", mimeType)
	if disp := mime.FormatMediaType("inline", map[string]string{"filename": row.DisplayName()}); disp != "" {
		w.Header().Set("Content-Disposition", disp)
	}
	if ifNoneMatch(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	// Only the committed prefix (row.Size) is ever exposed; uncommitted tail
	// bytes from a failed/partial request are never served.
	sr := io.NewSectionReader(f, 0, row.Size)
	http.ServeContent(w, r, row.DisplayName(), info.ModTime(), sr)
}

// handleError maps package errors to the unified Gateway envelope.
func (h *Handler) handleError(w http.ResponseWriter, r *http.Request, err error) {
	var ule *UploadTooLargeError
	if errors.As(err, &ule) {
		writeEnvelope(w, r, http.StatusRequestEntityTooLarge, protocol.CodeUploadTooLarge,
			"upload too large", nil, map[string]any{
				"reason":    "UPLOAD_TOO_LARGE",
				"max_bytes": ule.MaxBytes,
			})
		return
	}
	var om *OffsetMismatchError
	if errors.As(err, &om) {
		details := map[string]any{"reason": "UPLOAD_OFFSET_MISMATCH"}
		if om.Reason != "" {
			details["detail"] = om.Reason
		}
		writeEnvelope(w, r, http.StatusConflict, CodeUploadOffsetMismatch,
			"upload offset mismatch", map[string]any{
				"client_file_id": om.ClientFileID,
				"upload_offset":  om.CurrentOffset,
			}, details)
		return
	}
	var cm *ChecksumMismatchError
	if errors.As(err, &cm) {
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed,
			"content sha256 mismatch", nil, map[string]any{"reason": "CHECKSUM_MISMATCH"})
		return
	}
	var ve *ValidationError
	if errors.As(err, &ve) {
		reason := ve.Reason
		if reason == "" {
			reason = "VALIDATION_FAILED"
		}
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, ve.Error(), nil,
			map[string]any{"reason": reason})
		return
	}
	switch {
	case errors.Is(err, ErrInvalidClientID):
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "invalid client_file_id", nil,
			map[string]any{"reason": "INVALID_CLIENT_FILE_ID"})
	case errors.Is(err, ErrForbidden):
		writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "forbidden", nil,
			map[string]any{"reason": "TENANT_FORBIDDEN"})
	case errors.Is(err, ErrThumbUnavailable):
		writeEnvelope(w, r, http.StatusNotFound, CodeAttachmentNotFound, "thumbnail not available", nil,
			map[string]any{"reason": "THUMBNAIL_UNAVAILABLE"})
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrLocalOriginalGone):
		writeEnvelope(w, r, http.StatusNotFound, CodeAttachmentNotFound, "attachment not found", nil,
			map[string]any{"reason": "ATTACHMENT_NOT_FOUND"})
	case errors.Is(err, context.Canceled):
		writeEnvelope(w, r, http.StatusRequestTimeout, CodeInternalError, "request canceled", nil,
			map[string]any{"reason": "REQUEST_CANCELED"})
	default:
		if h.svc != nil && h.svc.logger != nil {
			h.svc.logger.WarnContext(r.Context(), "attachments: handler error", "error", err)
		}
		writeEnvelope(w, r, http.StatusInternalServerError, CodeInternalError, "internal error", nil, nil)
	}
}

// jobErrorData mirrors protocol JobError.
type jobErrorData struct {
	Code      int    `json:"code"`
	Message   string `json:"message,omitempty"`
	Retryable bool   `json:"retryable"`
}

// attachmentResponseData aligns with protocol AttachmentUploadData
// (protocol/openapi.yaml #/components/schemas/AttachmentUploadData) and adds
// upload_offset / upstream_file_id / kind / upload_progress extension fields
// (clients ignore unknown fields per the frozen contract).
type attachmentResponseData struct {
	ClientFileID   string        `json:"client_file_id"`
	Size           *int64        `json:"size,omitempty"`
	BytesReceived  *int64        `json:"bytes_received,omitempty"`
	UploadOffset   int64         `json:"upload_offset"`
	Sha256         *string       `json:"sha256,omitempty"`
	UploadState    string        `json:"upload_state"`
	FileID         *string       `json:"file_id,omitempty"`
	UpstreamFileID *string       `json:"upstream_file_id,omitempty"`
	Name           *string       `json:"name,omitempty"`
	MediaType      *string       `json:"media_type,omitempty"`
	Kind           *string       `json:"kind,omitempty"`
	ExpiresAtMs    *int64        `json:"expires_at_ms,omitempty"`
	Error          *jobErrorData `json:"error,omitempty"`
	UploadProgress *float64      `json:"upload_progress,omitempty"`
}

// contractUploadState maps internal DB states to the frozen contract enum
// (uploading | stored | transferring | ready | failed | expired).
func contractUploadState(state string) string {
	switch state {
	case StateReceiving:
		return "uploading"
	case StateReadyLocal:
		return "stored"
	case StateTransferring:
		return "transferring"
	case StateReadyUpstream:
		return "ready"
	case StateFailed:
		return "failed"
	default:
		return state
	}
}

func buildAttachmentData(row *Attachment) attachmentResponseData {
	total := row.Size
	if row.ExpectedSize != nil && *row.ExpectedSize > total && row.UploadState == StateReceiving {
		total = *row.ExpectedSize
	}
	bytesReceived := row.Size
	size := total
	sha := row.SHA256
	name := row.DisplayName()
	mimeType := row.MimeType
	kind := row.Kind
	data := attachmentResponseData{
		ClientFileID:   row.ClientFileID,
		Size:           &size,
		BytesReceived:  &bytesReceived,
		UploadOffset:   row.Size,
		Sha256:         sha,
		UploadState:    contractUploadState(row.UploadState),
		FileID:         row.UpstreamFileID,
		UpstreamFileID: row.UpstreamFileID,
		Name:           &name,
		MediaType:      &mimeType,
		Kind:           &kind,
		ExpiresAtMs:    row.ExpiresAtMs,
	}
	if row.ErrorCode != nil {
		msg := ""
		if row.ErrorMsg != nil {
			msg = *row.ErrorMsg
		}
		data.Error = &jobErrorData{
			Code:      *row.ErrorCode,
			Message:   msg,
			Retryable: row.UploadState == StateReadyLocal,
		}
	}
	var progress float64
	if row.UploadState == StateReceiving {
		if row.ExpectedSize != nil && *row.ExpectedSize > 0 {
			progress = float64(row.Size) / float64(*row.ExpectedSize)
			if progress < 0 {
				progress = 0
			}
			if progress > 1 {
				progress = 1
			}
		}
	} else {
		progress = 1
	}
	data.UploadProgress = &progress
	return data
}

type responseEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      any            `json:"data,omitempty"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details,omitempty"`
}

func sanitizeRequestID(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 128 {
		if len(s) > 128 {
			s = s[:128]
		} else {
			return ""
		}
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '-' || r == '_' || r == '.' || r == ':' {
			continue
		}
		return ""
	}
	return s
}

func requestIDFor(r *http.Request) string {
	if r != nil {
		if id := sanitizeRequestID(r.Header.Get("X-Request-ID")); id != "" {
			return id
		}
	}
	return ulid.Make().String()
}

func writeEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	rid := requestIDFor(r)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Request-ID", rid)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(responseEnvelope{
		Code:      code,
		Msg:       msg,
		Data:      data,
		RequestID: rid,
		Details:   details,
	})
}

func ifNoneMatch(header, etag string) bool {
	header = strings.TrimSpace(header)
	if header == "" || etag == "" {
		return false
	}
	if header == "*" {
		return true
	}
	for _, part := range strings.Split(header, ",") {
		p := strings.TrimSpace(part)
		p = strings.TrimPrefix(p, "W/")
		if p == etag {
			return true
		}
	}
	return false
}
