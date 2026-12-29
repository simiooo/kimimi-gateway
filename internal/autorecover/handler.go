package autorecover

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// InternalHookConfig configures the loopback-only hook receiver.
type InternalHookConfig struct {
	// DataDir locates hook_secret; the secret is created on startup when
	// absent so hook-relay can read it.
	DataDir string
	// Notes claims pending context notes for Hook additionalContext.
	Notes *NoteService
	// Healer, when set, receives StopFailure BridgeErrors asynchronously
	// through the six gates.
	Healer *Healer
	// Secret optionally supplies the hook secret directly (overrides DataDir).
	Secret []byte
	// AutoOnStopFailure enables asynchronous Healer.Trigger on StopFailure.
	// The plan default is enabled; the zero value keeps it enabled.
	AutoOnStopFailure bool
	// DisableOnStopFailure explicitly turns off the StopFailure -> Healer
	// callback.
	DisableOnStopFailure bool
	// StopFailureHandler optionally receives StopFailure BridgeErrors
	// asynchronously instead of (or in addition to) Healer.
	StopFailureHandler func(BridgeError)
	// AsyncTimeout bounds StopFailure background work (default 60s).
	AsyncTimeout time.Duration
}

// HookHandler is the internal http.Handler mounted at POST
// /internal/hooks/event. It rejects non-loopback RemoteAddr, validates the
// shared secret in constant time and is fail-closed on missing secrets.
type HookHandler struct {
	cfg    InternalHookConfig
	secret []byte

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// NewInternalHookHandler constructs the internal Hook receiver. The returned
// *HookHandler implements http.Handler and provides Close().
func NewInternalHookHandler(cfg InternalHookConfig) *HookHandler {
	if cfg.AsyncTimeout <= 0 {
		cfg.AsyncTimeout = 60 * time.Second
	}
	var secret []byte
	if len(cfg.Secret) > 0 {
		secret = []byte(strings.TrimSpace(string(cfg.Secret)))
	} else if strings.TrimSpace(cfg.DataDir) != "" {
		if s, err := LoadOrCreateHookSecret(cfg.DataDir); err == nil {
			secret = s
		}
	}
	return &HookHandler{cfg: cfg, secret: secret}
}

// InternalHookHandler is the package-level constructor matching the ticket
// terminology. It returns a *HookHandler which is an http.Handler.
func InternalHookHandler(cfg InternalHookConfig) *HookHandler {
	return NewInternalHookHandler(cfg)
}

// InternalHookHandler builds a loopback-only hook receiver bound to this
// Healer (auto-wired notes and StopFailure recovery callback).
func (h *Healer) InternalHookHandler(cfg InternalHookConfig) *HookHandler {
	if cfg.Healer == nil {
		cfg.Healer = h
	}
	if cfg.Notes == nil && h != nil {
		cfg.Notes = h.notes
	}
	return NewInternalHookHandler(cfg)
}

// Close waits for background StopFailure goroutines started by this handler

// (when no Healer tracks them) and prevents new ones.
func (h *HookHandler) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.wg.Wait()
}

func (h *HookHandler) startAsync(fn func(ctx context.Context)) bool {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return false
	}
	h.wg.Add(1)
	timeout := h.cfg.AsyncTimeout
	h.mu.Unlock()
	go func() {
		defer h.wg.Done()
		defer func() { _ = recover() }()
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		fn(ctx)
	}()
	return true
}

func writeJSON(w http.ResponseWriter, status int, payload []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func isLoopbackRemoteAddr(remoteAddr string) bool {
	host := strings.TrimSpace(remoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return ip.IsLoopback()
}

func rawStringField(raw map[string]json.RawMessage, keys ...string) string {
	for _, k := range keys {
		val, ok := raw[k]
		if !ok || len(val) == 0 {
			continue
		}
		var s string
		if err := json.Unmarshal(val, &s); err == nil {
			if strings.TrimSpace(s) != "" {
				return s
			}
		}
	}
	return ""
}

// ServeHTTP handles POST /internal/hooks/event.
func (h *HookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, []byte(`{}`))
		return
	}
	if !isLoopbackRemoteAddr(r.RemoteAddr) {
		writeJSON(w, http.StatusForbidden, []byte(`{}`))
		return
	}
	headerSecret := r.Header.Get(HookSecretHeader)
	if len(h.secret) == 0 || subtle.ConstantTimeCompare([]byte(headerSecret), h.secret) != 1 {
		writeJSON(w, http.StatusForbidden, []byte(`{}`))
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, HookRelayMaxStdinBytes+1))
	if err != nil || len(body) > HookRelayMaxStdinBytes {
		writeJSON(w, http.StatusBadRequest, []byte(`{}`))
		return
	}
	if len(body) == 0 || !json.Valid(body) {
		writeJSON(w, http.StatusBadRequest, []byte(`{}`))
		return
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		writeJSON(w, http.StatusBadRequest, []byte(`{}`))
		return
	}
	sessionID := rawStringField(raw, "session_id", "sessionId", "session")
	if sessionID == "" {
		sessionID = strings.TrimSpace(r.URL.Query().Get("session_id"))
	}
	agentID := rawStringField(raw, "agent_id", "agentId")
	event := rawStringField(raw, "hook_event_name", "event", "hookEventName", "event_name")
	if event == "" {
		event = strings.TrimSpace(r.URL.Query().Get("event"))
	}

	switch {
	case strings.EqualFold(event, "PostToolBatch"):
		// Ordering is deliberate: a PostToolBatch hook means the model has
		// already consumed previous injections and ran a tool batch, so confirm
		// old delivered notes as consumed BEFORE claiming new notes for this
		// batch (this never marks the newly claimed notes consumed).
		if sessionID != "" && h.cfg.Notes != nil {
			_, _ = h.cfg.Notes.ConfirmConsumedBySession(r.Context(), sessionID)
		}
		h.respondWithNotes(w, r, sessionID, agentID, event)
	case strings.EqualFold(event, "UserPromptSubmit"), strings.EqualFold(event, "SessionStart"):
		h.respondWithNotes(w, r, sessionID, agentID, event)
	case strings.EqualFold(event, "StopFailure"):
		h.handleStopFailure(w, r, raw, sessionID, agentID)
	default:
		writeJSON(w, http.StatusOK, []byte(`{}`))
	}
}

func (h *HookHandler) respondWithNotes(w http.ResponseWriter, r *http.Request, sessionID, agentID, event string) {
	if sessionID == "" || h.cfg.Notes == nil {
		writeJSON(w, http.StatusOK, []byte(`{}`))
		return
	}
	_, joined, err := h.cfg.Notes.ClaimNotesForHook(
		r.Context(), sessionID, agentID,
		DefaultMaxClaimNotes, DefaultMaxTotalRunes, DefaultMaxPerNoteRunes, event)
	if err != nil || joined == "" {
		writeJSON(w, http.StatusOK, []byte(`{}`))
		return
	}
	payload, err := json.Marshal(struct {
		HookSpecificOutput struct {
			AdditionalContext string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}{
		HookSpecificOutput: struct {
			AdditionalContext string `json:"additionalContext"`
		}{AdditionalContext: joined},
	})
	if err != nil {
		writeJSON(w, http.StatusOK, []byte(`{}`))
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func (h *HookHandler) handleStopFailure(w http.ResponseWriter, r *http.Request, raw map[string]json.RawMessage, sessionID, agentID string) {
	errorType := rawStringField(raw, "errorType", "error_type", "type")
	errorMessage := rawStringField(raw, "errorMessage", "error_message", "message")
	if errorType == "" || errorMessage == "" {
		if errRaw, ok := raw["error"]; ok && len(errRaw) > 0 {
			var nested map[string]json.RawMessage
			if json.Unmarshal(errRaw, &nested) == nil {
				if errorType == "" {
					errorType = rawStringField(nested, "name", "type", "errorType")
				}
				if errorMessage == "" {
					errorMessage = rawStringField(nested, "message", "errorMessage")
				}
			} else {
				var s string
				if json.Unmarshal(errRaw, &s) == nil {
					errorMessage = s
				}
			}
		}
	}
	failedTurnID := rawStringField(raw, "failed_turn_id", "failedTurnId", "turn_id", "turnId")

	bErr := BridgeErrorFromStopFailure(errorType, errorMessage)
	if agentID != "" {
		bErr.AgentID = agentID
	}
	if failedTurnID != "" {
		bErr.FailedTurnID = failedTurnID
	}

	// Always answer {} immediately so the Hook never slows down Kimi CLI. The
	// recovery work runs asynchronously under a bounded context.
	autoEnabled := !h.cfg.DisableOnStopFailure
	stopHandler := h.cfg.StopFailureHandler
	healer := h.cfg.Healer
	if stopHandler != nil || (healer != nil && autoEnabled && sessionID != "") {
		work := func(ctx context.Context) {
			if stopHandler != nil {
				stopHandler(bErr)
				return
			}
			if healer != nil && sessionID != "" {
				_, _ = healer.Trigger(ctx, TriggerRequest{
					SessionID:    sessionID,
					AgentID:      agentID,
					Err:          bErr,
					Source:       SourceAuto,
					FailedTurnID: failedTurnID,
				})
			}
		}
		if healer != nil && stopHandler == nil {
			healer.runAsync(work)
		} else {
			h.startAsync(work)
		}
	}
	writeJSON(w, http.StatusOK, []byte(`{}`))
}

// --- Management REST API (/api/v1/sessions/{sid}/recovery:...) ---

// CheckPermFunc authorizes a principal against a session. It must return nil
// when allowed and an error (ideally *PermissionError) when denied.
type CheckPermFunc func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error

// PermissionError maps to HTTP 403 / gateway code 42010 by default.
type PermissionError struct {
	Code   int
	Reason string
}

func (e *PermissionError) Error() string {
	if e.Reason != "" {
		return "autorecover: permission denied: " + e.Reason
	}
	return "autorecover: permission denied"
}

func (e *PermissionError) GatewayCode() int {
	if e.Code != 0 {
		return e.Code
	}
	return tenancy.CodeTenantForbidden
}

// ManagementConfig configures the management handlers.
type ManagementConfig struct {
	Healer      *Healer
	Notes       *NoteService
	UserFromReq func(r *http.Request) (tenancy.Principal, bool)
	CheckPerm   CheckPermFunc
	Resolver    *tenancy.Resolver
}

// ManagementOption adjusts a ManagementConfig.
type ManagementOption func(*ManagementConfig)

// WithCheckPerm injects a custom permission function.
func WithCheckPerm(fn CheckPermFunc) ManagementOption {
	return func(c *ManagementConfig) { c.CheckPerm = fn }
}

// WithResolver injects a tenancy.Resolver used for CanRead/CanWrite checks.
func WithResolver(r *tenancy.Resolver) ManagementOption {
	return func(c *ManagementConfig) { c.Resolver = r }
}

// WithNotes injects a NoteService (used for pending counts).
func WithNotes(ns *NoteService) ManagementOption {
	return func(c *ManagementConfig) { c.Notes = ns }
}

// WithUserFromReq injects the principal extraction function.
func WithUserFromReq(fn func(r *http.Request) (tenancy.Principal, bool)) ManagementOption {
	return func(c *ManagementConfig) { c.UserFromReq = fn }
}

type apiEnvelope struct {
	Code      int    `json:"code"`
	Msg       string `json:"msg"`
	Data      any    `json:"data,omitempty"`
	Details   any    `json:"details,omitempty"`
	RequestID string `json:"request_id"`
}

func requestIDFrom(r *http.Request) string {
	if v := strings.TrimSpace(r.Header.Get("X-Request-Id")); v != "" {
		return v
	}
	return ulidMake()
}

func ulidMake() string {
	return ulid.Make().String()
}

// NewManagementHandler builds the management handler for
// GET /api/v1/sessions/{sid}/recovery-state,
// POST /api/v1/sessions/{sid}/recovery:trigger and
// POST /api/v1/sessions/{sid}/recovery:reset.
func NewManagementHandler(cfg ManagementConfig, opts ...ManagementOption) (http.Handler, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.Healer == nil {
		return nil, errors.New("autorecover: management handler requires healer")
	}
	if cfg.UserFromReq == nil {
		cfg.UserFromReq = func(*http.Request) (tenancy.Principal, bool) {
			return tenancy.Principal{}, false
		}
	}
	checkPerm := cfg.CheckPerm
	if checkPerm == nil {
		if cfg.Resolver != nil {
			resolver := cfg.Resolver
			checkPerm = func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error {
				dec, err := resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
				if err != nil {
					return &PermissionError{Reason: "acl_error"}
				}
				if needWrite && !dec.CanWrite {
					return &PermissionError{Reason: "write_denied"}
				}
				if !needWrite && !dec.CanRead {
					return &PermissionError{Reason: "read_denied"}
				}
				return nil
			}
		} else {
			checkPerm = func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error {
				return &PermissionError{Reason: "no_acl_configured"}
			}
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/sessions/{sid}/recovery-state", func(w http.ResponseWriter, r *http.Request) {
		p, ok := cfg.UserFromReq(r)
		if !ok {
			writeEnvelope(w, http.StatusUnauthorized, apiEnvelope{
				Code: 40101, Msg: "UNAUTHORIZED", RequestID: requestIDFrom(r),
			})
			return
		}
		sid := r.PathValue("sid")
		if err := checkPerm(r.Context(), p, sid, false); err != nil {
			writePermError(w, r, err)
			return
		}
		status := cfg.Healer.Status(sid)
		writeEnvelope(w, http.StatusOK, apiEnvelope{
			Code: 0, Msg: "ok", Data: status, RequestID: requestIDFrom(r),
		})
	})
	mux.HandleFunc("POST /api/v1/sessions/{sid}/recovery:trigger", func(w http.ResponseWriter, r *http.Request) {
		p, ok := cfg.UserFromReq(r)
		if !ok {
			writeEnvelope(w, http.StatusUnauthorized, apiEnvelope{
				Code: 40101, Msg: "UNAUTHORIZED", RequestID: requestIDFrom(r),
			})
			return
		}
		sid := r.PathValue("sid")
		if err := checkPerm(r.Context(), p, sid, true); err != nil {
			writePermError(w, r, err)
			return
		}
		var body struct {
			Instruction  string          `json:"instruction"`
			Mode         string          `json:"mode"`
			Layer        string          `json:"layer"`
			NumericCode  int             `json:"numeric_code"`
			Category     ErrorCategory   `json:"category"`
			Message      string          `json:"message"`
			SideEffect   SideEffectState `json:"side_effect"`
			FailedTurnID string          `json:"failed_turn_id"`
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, 64*1024))
		if err != nil {
			writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
				Code: 40001, Msg: "INVALID_BODY", RequestID: requestIDFrom(r),
			})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
					Code: 40001, Msg: "INVALID_BODY", RequestID: requestIDFrom(r),
				})
				return
			}
		}
		bErr := BridgeError{
			Layer:        body.Layer,
			NumericCode:  body.NumericCode,
			Category:     body.Category,
			Message:      body.Message,
			SideEffect:   body.SideEffect,
			FailedTurnID: body.FailedTurnID,
		}
		if bErr.Category == "" && bErr.Message == "" && bErr.NumericCode == 0 && bErr.Layer == "" {
			bErr = BridgeError{
				Layer:      "gateway",
				Category:   CategoryTransientNetwork,
				Message:    "Manual recovery requested by user",
				SideEffect: SideEffectUnknown,
				Retryable:  true,
			}
			if strings.TrimSpace(body.Instruction) != "" {
				bErr.Message = body.Instruction
			}
			if body.Mode == "continue" {
				bErr.SideEffect = SideEffectNone
			}
		}
		res, err := cfg.Healer.TriggerManual(r.Context(), sid, body.Instruction, bErr)
		if err != nil {
			var fused *AutoRecoveryFusedError
			if errors.As(err, &fused) || errors.Is(err, ErrAutoRecoveryFused) {
				writeEnvelope(w, http.StatusConflict, apiEnvelope{
					Code:      CodeAutoRecoveryFused,
					Msg:       "AUTO_RECOVERY_FUSED",
					Details:   map[string]any{"reason": "AUTO_RECOVERY_FUSED"},
					RequestID: requestIDFrom(r),
				})
				return
			}
			writeEnvelope(w, http.StatusInternalServerError, apiEnvelope{
				Code: 50001, Msg: "RECOVERY_TRIGGER_FAILED", Data: res, RequestID: requestIDFrom(r),
			})
			return
		}
		if !res.Allowed {
			if res.Code == CodeAutoRecoveryFused {
				writeEnvelope(w, http.StatusConflict, apiEnvelope{
					Code:      CodeAutoRecoveryFused,
					Msg:       "AUTO_RECOVERY_FUSED",
					Details:   map[string]any{"reason": "AUTO_RECOVERY_FUSED"},
					RequestID: requestIDFrom(r),
				})
				return
			}
			writeEnvelope(w, http.StatusConflict, apiEnvelope{
				Code: 42012,
				Msg:  "RECOVERY_BLOCKED",
				Details: map[string]any{
					"reason": res.Reason,
					"gate":   res.Gate,
				},
				Data:      res,
				RequestID: requestIDFrom(r),
			})
			return
		}
		writeEnvelope(w, http.StatusOK, apiEnvelope{
			Code: 0, Msg: "ok", Data: res, RequestID: requestIDFrom(r),
		})
	})
	mux.HandleFunc("POST /api/v1/sessions/{sid}/recovery:reset", func(w http.ResponseWriter, r *http.Request) {
		p, ok := cfg.UserFromReq(r)
		if !ok {
			writeEnvelope(w, http.StatusUnauthorized, apiEnvelope{
				Code: 40101, Msg: "UNAUTHORIZED", RequestID: requestIDFrom(r),
			})
			return
		}
		sid := r.PathValue("sid")
		if err := checkPerm(r.Context(), p, sid, true); err != nil {
			writePermError(w, r, err)
			return
		}
		cfg.Healer.ResetBudget(sid)
		status := cfg.Healer.Status(sid)
		writeEnvelope(w, http.StatusOK, apiEnvelope{
			Code: 0, Msg: "ok", Data: status, RequestID: requestIDFrom(r),
		})
	})
	return mux, nil
}

// ManagementHandler is an alias for NewManagementHandler.
func ManagementHandler(cfg ManagementConfig, opts ...ManagementOption) (http.Handler, error) {
	return NewManagementHandler(cfg, opts...)
}

// ManagementHandler builds a management handler bound to this Healer.
func (h *Healer) ManagementHandler(userFromReq func(r *http.Request) (tenancy.Principal, bool), opts ...ManagementOption) http.Handler {
	cfg := ManagementConfig{Healer: h, UserFromReq: userFromReq}
	if h != nil {
		cfg.Notes = h.notes
	}
	handler, err := NewManagementHandler(cfg, opts...)
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeEnvelope(w, http.StatusInternalServerError, apiEnvelope{
				Code: 50001, Msg: "MANAGEMENT_HANDLER_UNAVAILABLE", RequestID: requestIDFrom(r),
			})
		})
	}
	return handler
}

func writeEnvelope(w http.ResponseWriter, status int, env apiEnvelope) {
	payload, err := json.Marshal(env)
	if err != nil {
		payload = []byte(`{"code":50001,"msg":"marshal_error","request_id":""}`)
		status = http.StatusInternalServerError
	}
	writeJSON(w, status, payload)
}

func writePermError(w http.ResponseWriter, r *http.Request, err error) {
	code := tenancy.CodeTenantForbidden
	var permErr *PermissionError
	if errors.As(err, &permErr) {
		code = permErr.GatewayCode()
	} else if errors.Is(err, tenancy.ErrNotFound) {
		// Resource not found is still denied without leaking membership info.
		code = tenancy.CodeTenantForbidden
	}
	writeEnvelope(w, http.StatusForbidden, apiEnvelope{
		Code:      code,
		Msg:       "TENANT_FORBIDDEN",
		RequestID: requestIDFrom(r),
	})
}
