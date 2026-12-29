package preview

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

const (
	maxManifestBodyBytes = 64 << 10
	maxRequestIDLen      = 128
)

// UserContextFunc adapts the upper-layer auth middleware to the preview
// handler: it returns the authenticated user ID and whether the user is admin.
type UserContextFunc func(r *http.Request) (userID string, isAdmin bool)

// DefaultUserContext reads tenancy.Principal injected by auth.RequireAuth.
func DefaultUserContext(r *http.Request) (string, bool) {
	if p, ok := auth.UserFromContext(r.Context()); ok {
		return p.UserID, p.IsAdmin()
	}
	return "", false
}

// HandlerOption configures the HTTP handler.
type HandlerOption func(*handler)

// WithUserContext overrides how the authenticated user is resolved.
func WithUserContext(fn UserContextFunc) HandlerOption {
	return func(h *handler) {
		if fn != nil {
			h.userContext = fn
		}
	}
}

type handler struct {
	svc         *Service
	userContext UserContextFunc
}

// NewHandler returns an http.Handler serving:
//
//	POST /api/v1/preview/manifest
//	GET  /api/v1/preview/file?ticket=<hmac-ticket>
//
// Callers mount it with mux.Mount("/", preview.NewHandler(svc)).
func NewHandler(svc *Service, opts ...HandlerOption) http.Handler {
	h := &handler{svc: svc, userContext: DefaultUserContext}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

type requestIDContextKey struct{}

type responseEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      any            `json:"data,omitempty"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details,omitempty"`
}

func sanitizeRequestID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > maxRequestIDLen {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x21 || raw[i] > 0x7e {
			return ""
		}
	}
	return raw
}

func requestIDFor(r *http.Request) string {
	if r != nil {
		if id, ok := r.Context().Value(requestIDContextKey{}).(string); ok && id != "" {
			return id
		}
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

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rid := requestIDFor(r)
	r = r.WithContext(context.WithValue(r.Context(), requestIDContextKey{}, rid))
	if r.Header.Get("X-Request-ID") == "" {
		w.Header().Set("X-Request-ID", rid)
	}
	switch r.URL.Path {
	case "/api/v1/preview/manifest":
		if r.Method != http.MethodPost {
			writeEnvelope(w, r, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "method not allowed", nil,
				map[string]any{"reason": "METHOD_NOT_ALLOWED"})
			return
		}
		h.handleManifest(w, r)
	case "/api/v1/preview/file":
		if r.Method != http.MethodGet {
			writeEnvelope(w, r, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "method not allowed", nil,
				map[string]any{"reason": "METHOD_NOT_ALLOWED"})
			return
		}
		h.handleFile(w, r)
	default:
		writeEnvelope(w, r, http.StatusNotFound, CodeRouteNotFound, "route not found", nil,
			map[string]any{"reason": "ROUTE_NOT_FOUND"})
	}
}

type manifestRequestBody struct {
	Target    *gen.PreviewTarget `json:"target"`
	TicketFor *[]string          `json:"ticket_for"`

	// Flat target compatibility fields.
	Kind      gen.PreviewKind    `json:"kind"`
	Source    *gen.PreviewSource `json:"source"`
	Line      *int               `json:"line"`
	URLSuffix *string            `json:"url_suffix"`
}

func (h *handler) handleManifest(w http.ResponseWriter, r *http.Request) {
	userID, _ := h.userContext(r)
	if strings.TrimSpace(userID) == "" {
		writeEnvelope(w, r, http.StatusUnauthorized, CodeTicketInvalid, "unauthorized", nil,
			map[string]any{"reason": "unauthorized"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxManifestBodyBytes)
	var body manifestRequestBody
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&body); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeEnvelope(w, r, http.StatusRequestEntityTooLarge, 41307, "request body too large", nil,
				map[string]any{"reason": "request_too_large"})
			return
		}
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "invalid request body", nil,
			map[string]any{"reason": "invalid_json"})
		return
	}
	req := gen.PreviewManifestRequest{TicketFor: body.TicketFor}
	switch {
	case body.Target != nil:
		req.Target = *body.Target
	case body.Source != nil:
		req.Target = gen.PreviewTarget{
			Kind:      body.Kind,
			Source:    *body.Source,
			Line:      body.Line,
			UrlSuffix: body.URLSuffix,
		}
	default:
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "preview target is required", nil,
			map[string]any{"reason": "missing_target"})
		return
	}
	manifest, err := h.svc.Manifest(r.Context(), userID, req)
	if err != nil {
		h.writeServiceError(w, r, err)
		return
	}
	writeEnvelope(w, r, http.StatusOK, 0, "ok", manifest, nil)
}

func (h *handler) handleFile(w http.ResponseWriter, r *http.Request) {
	ticket := r.URL.Query().Get("ticket")
	if ticket == "" {
		writeEnvelope(w, r, http.StatusUnauthorized, CodeTicketInvalid, "invalid preview ticket", nil,
			map[string]any{"reason": "ticket_invalid"})
		return
	}
	claims, terr := h.svc.signer.Verify(ticket, h.svc.now())
	if terr != nil {
		if errors.Is(terr, ErrTicketExpired) {
			writeEnvelope(w, r, http.StatusUnauthorized, CodeTicketInvalid, "ticket expired", nil,
				map[string]any{"reason": "ticket_expired"})
			return
		}
		writeEnvelope(w, r, http.StatusUnauthorized, CodeTicketInvalid, "invalid preview ticket", nil,
			map[string]any{"reason": "ticket_invalid"})
		return
	}

	// Re-validate the path against the current ACL-derived whitelist and hard
	// blacklist on every stream request (revocation must take effect even for
	// a still-valid ticket).
	realPath, err := h.svc.policy.Resolve(r.Context(), claims.UserID, claims.RealPath)
	if err != nil {
		h.writeServiceError(w, r, err)
		return
	}

	f, err := os.Open(realPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			h.writeServiceError(w, r, ErrPathNotFound)
			return
		}
		h.logError(r, err)
		writeEnvelope(w, r, http.StatusInternalServerError, CodeInternalError, "internal error", nil, nil)
		return
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		h.logError(r, err)
		writeEnvelope(w, r, http.StatusInternalServerError, CodeInternalError, "internal error", nil, nil)
		return
	}
	if st.IsDir() {
		h.writeServiceError(w, r, ErrIsDirectory)
		return
	}
	if !st.Mode().IsRegular() {
		h.writeServiceError(w, r, ErrNotRegularFile)
		return
	}

	prefix := make([]byte, sniffBytes)
	n, readErr := f.ReadAt(prefix, 0)
	if readErr != nil && !errors.Is(readErr, io.EOF) && n == 0 {
		h.logError(r, readErr)
		writeEnvelope(w, r, http.StatusInternalServerError, CodeInternalError, "internal error", nil, nil)
		return
	}
	prefix = prefix[:n]
	info := ClassifyFileDetails(realPathBase(realPath), realPath, prefix)
	if info.Class == ClassImage && st.Size() > h.svc.cfg.MaxImageBytes {
		h.writeServiceError(w, r, ErrTooLarge)
		return
	}

	size := st.Size()
	chunkLimit := h.svc.chunkLimitFor(info)
	mtimeMs := st.ModTime().UnixMilli()
	etag := FileETag(size, mtimeMs)
	hdr := w.Header()
	hdr.Set("ETag", etag)
	hdr.Set("Last-Modified", st.ModTime().UTC().Format(http.TimeFormat))
	hdr.Set("Accept-Ranges", "bytes")
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Set("Cache-Control", "private, max-age=0, must-revalidate")
	hdr.Set("Content-Type", streamContentType(info))
	if info.IsSVG {
		hdr.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'")
	}
	if claims.Size != size || claims.MtimeMs != mtimeMs {
		hdr.Set("X-File-Modified", "true")
	}

	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	rangeHeader := r.Header.Get("Range")
	start := int64(0)
	length := size
	partial := false
	rangeLimit := h.svc.cfg.ChunkMaxBytes
	if rangeHeader != "" {
		rs, re, ok, multi := parseByteRange(rangeHeader, size)
		if multi {
			// Multi-range requests are not supported as multipart; ignore the
			// header and serve the chunk-limited 200 representation.
			hdr.Set("X-Preview-Range-Ignored", "multiple")
		} else if !ok {
			hdr.Set("Content-Range", "bytes */"+strconv.FormatInt(size, 10))
			writeEnvelope(w, r, http.StatusRequestedRangeNotSatisfiable, CodeRangeNotSatisfiable,
				"range not satisfiable", nil, map[string]any{"reason": "range_not_satisfiable"})
			return
		} else {
			partial = true
			start = rs
			length = re - rs + 1
			if length > rangeLimit {
				length = rangeLimit
				hdr.Set("X-Preview-Chunk-Limit", strconv.FormatInt(rangeLimit, 10))
				hdr.Set("X-Preview-Truncated", "true")
			}
		}
	}

	if !partial {
		if length > chunkLimit {
			length = chunkLimit
			hdr.Set("X-Preview-Chunk-Limit", strconv.FormatInt(chunkLimit, 10))
			hdr.Set("X-Preview-Truncated", "true")
		}
		hdr.Set("Content-Length", strconv.FormatInt(length, 10))
		w.WriteHeader(http.StatusOK)
	} else {
		hdr.Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+
			strconv.FormatInt(start+length-1, 10)+"/"+strconv.FormatInt(size, 10))
		hdr.Set("Content-Length", strconv.FormatInt(length, 10))
		w.WriteHeader(http.StatusPartialContent)
	}

	if length > 0 {
		if _, err := io.CopyN(w, io.NewSectionReader(f, start, length), length); err != nil {
			// Client disconnects and broken pipes are normal for streams.
			if !errors.Is(err, io.ErrClosedPipe) {
				h.logError(r, err)
			}
		}
	}
}

func realPathBase(p string) string {
	if idx := strings.LastIndexAny(p, `/\`); idx >= 0 && idx+1 < len(p) {
		return p[idx+1:]
	}
	return p
}

func streamContentType(info FileInfo) string {
	switch info.Class {
	case ClassMarkdown:
		return "text/markdown; charset=utf-8"
	case ClassSource:
		return "text/plain; charset=utf-8"
	case ClassImage:
		if info.IsSVG {
			return "image/svg+xml"
		}
		if info.MIME != "" {
			return info.MIME
		}
		return "application/octet-stream"
	default:
		return "application/octet-stream"
	}
}

func etagMatches(header, etag string) bool {
	if header == "" {
		return false
	}
	for _, part := range strings.Split(header, ",") {
		candidate := strings.TrimSpace(part)
		if candidate == "*" {
			return true
		}
		candidate = strings.TrimPrefix(candidate, "W/")
		if candidate == etag {
			return true
		}
	}
	return false
}

// parseByteRange parses a single "bytes=" Range header. It returns
// (start, end, ok, multi). Empty/invalid syntax or unsatisfiable ranges
// return ok=false; multi-range headers return multi=true so the caller can
// serve the full chunk-limited representation.
func parseByteRange(header string, size int64) (start, end int64, ok, multi bool) {
	if !strings.HasPrefix(strings.ToLower(header), "bytes=") {
		return 0, 0, false, false
	}
	spec := strings.TrimSpace(header[len("bytes="):])
	if spec == "" {
		return 0, 0, false, false
	}
	if strings.Contains(spec, ",") {
		return 0, 0, false, true
	}
	startStr, endStr, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false, false
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)
	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 || size <= 0 {
			return 0, 0, false, false
		}
		start = size - suffix
		if start < 0 {
			start = 0
		}
		return start, size - 1, true, false
	}
	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false, false
	}
	var e int64
	if endStr == "" {
		e = size - 1
	} else {
		parsedEnd, perr := strconv.ParseInt(endStr, 10, 64)
		if perr != nil || parsedEnd < s {
			return 0, 0, false, false
		}
		e = parsedEnd
		if e >= size {
			e = size - 1
		}
	}
	return s, e, true, false
}

func (h *handler) writeServiceError(w http.ResponseWriter, r *http.Request, err error) {
	var pe *PolicyError
	switch {
	case errors.As(err, &pe):
		details := map[string]any{"reason": pe.Reason}
		if pe.FileName != "" {
			details["file"] = pe.FileName
		}
		writeEnvelope(w, r, http.StatusForbidden, pe.GatewayCode(), "path forbidden by policy", nil, details)
	case errors.Is(err, ErrPathNotFound):
		writeEnvelope(w, r, http.StatusNotFound, CodeFileNotFound, "file not found", nil,
			map[string]any{"reason": "file_not_found"})
	case errors.Is(err, ErrIsDirectory):
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "path is a directory", nil,
			map[string]any{"reason": "path_is_directory"})
	case errors.Is(err, ErrNotRegularFile):
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "path is not a regular file", nil,
			map[string]any{"reason": "not_regular_file"})
	case errors.Is(err, ErrTooLarge):
		writeEnvelope(w, r, http.StatusRequestEntityTooLarge, CodeUploadTooLarge, "file too large", nil,
			map[string]any{"reason": "image_too_large"})
	case errors.Is(err, ErrInvalidTarget):
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "invalid preview target", nil,
			map[string]any{"reason": "invalid_target"})
	case errors.Is(err, ErrUnsupportedSource):
		writeEnvelope(w, r, http.StatusBadRequest, CodeValidationFailed, "unsupported preview source", nil,
			map[string]any{"reason": "unsupported_source"})
	case errors.Is(err, ErrUnauthorized):
		writeEnvelope(w, r, http.StatusUnauthorized, CodeTicketInvalid, "unauthorized", nil,
			map[string]any{"reason": "unauthorized"})
	default:
		h.logError(r, err)
		writeEnvelope(w, r, http.StatusInternalServerError, CodeInternalError, "internal error", nil, nil)
	}
}

func (h *handler) logError(r *http.Request, err error) {
	logger := h.svc.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("preview request failed", "request_id", requestIDFor(r), "error", err)
}
