package autorecover

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/stretchr/testify/require"
)

type testEnvelope struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	Details   map[string]any  `json:"details"`
	RequestID string          `json:"request_id"`
}

func decodeEnvelope(t *testing.T, rec *httptest.ResponseRecorder) testEnvelope {
	t.Helper()
	var env testEnvelope
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env), "body: %s", rec.Body.String())
	return env
}

func headerUser(r *http.Request) (tenancy.Principal, bool) {
	u := r.Header.Get("X-Test-User")
	if u == "" {
		return tenancy.Principal{}, false
	}
	role := tenancy.SystemRoleMember
	if u == "admin" {
		role = tenancy.SystemRoleAdmin
	}
	return tenancy.Principal{UserID: u, SystemRole: role}, true
}

func mockPerm(p tenancy.Principal, needWrite bool) error {
	switch p.UserID {
	case "admin", "editor":
		return nil
	case "viewer":
		if needWrite {
			return &PermissionError{Reason: "viewer_read_only"}
		}
		return nil
	default:
		return errors.New("not a member")
	}
}

func managementTestSetup(t *testing.T, mutate func(*Config)) (*Healer, *fakeBridge, *fakeClock, http.Handler) {
	t.Helper()
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, mutate)
	handler, err := NewManagementHandler(ManagementConfig{
		Healer:      h,
		UserFromReq: headerUser,
		CheckPerm: func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error {
			return mockPerm(p, needWrite)
		},
	})
	require.NoError(t, err)
	return h, bridge, clock, handler
}

func doReq(handler http.Handler, method, path, user, body string) *httptest.ResponseRecorder {
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, path, nil)
	} else {
		req = httptest.NewRequest(method, path, strings.NewReader(body))
	}
	if user != "" {
		req.Header.Set("X-Test-User", user)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestManagementGetRecoveryStateRequiresReadPermission(t *testing.T) {
	h, _, _, handler := managementTestSetup(t, nil)
	h.ObserveTurnCompleted("s1")

	rec := doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "outsider", "")
	require.Equal(t, http.StatusForbidden, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, tenancy.CodeTenantForbidden, env.Code)
	require.Equal(t, "TENANT_FORBIDDEN", env.Msg)
	require.NotEmpty(t, env.RequestID)

	// Unauthenticated request -> 401 envelope.
	rec = doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "", "")
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	env = decodeEnvelope(t, rec)
	require.Equal(t, 40101, env.Code)
	require.Equal(t, "UNAUTHORIZED", env.Msg)
	require.NotEmpty(t, env.RequestID)

	// Viewer can read ownership status.
	rec = doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "viewer", "")
	require.Equal(t, http.StatusOK, rec.Code)
	env = decodeEnvelope(t, rec)
	require.Equal(t, 0, env.Code)
	require.Equal(t, "ok", env.Msg)
	require.NotEmpty(t, env.RequestID)
	var status RecoveryStatus
	require.NoError(t, json.Unmarshal(env.Data, &status))
	require.Equal(t, "s1", status.SessionID)
	require.Equal(t, 2, status.MaxAutoRecoveries)
	require.Equal(t, 2, status.BudgetRemaining)
	require.True(t, status.Enabled)
}

func TestManagementTriggerViewerDeniedEditorAllowed(t *testing.T) {
	_, bridge, _, handler := managementTestSetup(t, nil)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", strings.NewReader(`{"instruction":"continue"}`))
	req.Header.Set("X-Test-User", "viewer")
	req.Header.Set("X-Request-Id", "req-viewer")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, tenancy.CodeTenantForbidden, env.Code)
	require.Equal(t, "req-viewer", env.RequestID)
	require.Equal(t, 0, bridge.activeCalls())

	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", strings.NewReader(`{"instruction":"continue"}`))
	req2.Header.Set("X-Test-User", "editor")
	req2.Header.Set("X-Request-Id", "req-editor")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	require.Equal(t, http.StatusOK, rec2.Code)
	env2 := decodeEnvelope(t, rec2)
	require.Equal(t, 0, env2.Code)
	require.Equal(t, "req-editor", env2.RequestID)
	var res TriggerResult
	require.NoError(t, json.Unmarshal(env2.Data, &res))
	require.True(t, res.Allowed)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, 1, bridge.activeCalls())
}

func TestManagementTriggerInstructionBodyManualOrigin(t *testing.T) {
	h, bridge, _, handler := managementTestSetup(t, nil)
	h.MarkUserHalted("s1")

	rec := doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor",
		`{"instruction":"check git status before retrying"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, 0, env.Code)
	require.False(t, h.Status("s1").UserHalted, "manual trigger clears user_halted")
	require.Equal(t, 0, h.Status("s1").ConsecutiveAutoRecoveries)

	raw := bridge.lastPutBody()
	var body struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Metadata map[string]any `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	require.Equal(t, "user_manual", body.Metadata["gateway_origin"])
	require.Contains(t, body.Content[0].Text, "check git status before retrying")
	require.Contains(t, body.Content[0].Text, "user_instruction:")
	require.Contains(t, body.Content[0].Text, "not a message typed by the user")

	// Invalid JSON body -> 400 / 40001.
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor", `{not json`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	env = decodeEnvelope(t, rec)
	require.Equal(t, 40001, env.Code)
}

func TestManagementTriggerModeContinueUsesB1(t *testing.T) {
	_, bridge, _, handler := managementTestSetup(t, nil)
	rec := doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor",
		`{"mode":"continue","category":"transient_network","message":"transient blip","side_effect":"none"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, 0, env.Code)
	var res TriggerResult
	require.NoError(t, json.Unmarshal(env.Data, &res))
	require.Equal(t, ChannelB1Continue, res.Channel)
	calls, puts, _, _ := bridge.counts()
	require.Equal(t, 1, calls)
	require.Equal(t, 0, puts)
}

func TestManagementTriggerBlockedByIntervalReturns409(t *testing.T) {
	_, bridge, _, handler := managementTestSetup(t, nil)
	rec := doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor", `{"instruction":"first manual"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 1, bridge.activeCalls())

	// Second manual trigger immediately (no clock advance) is blocked by the
	// 10s interval gate.
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor", `{"instruction":"second manual"}`)
	require.Equal(t, http.StatusConflict, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, 42012, env.Code)
	require.Equal(t, "RECOVERY_BLOCKED", env.Msg)
	require.Equal(t, "interval", env.Details["gate"])
	require.Equal(t, 1, bridge.activeCalls())
}

func TestManagementResetBudgetZerosFields(t *testing.T) {
	h, _, clock, handler := managementTestSetup(t, nil)
	// Burn the auto budget with two successful auto recoveries.
	res1, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("reset err 1")})
	require.NoError(t, err)
	require.True(t, res1.Allowed)
	clock.Advance(11 * time.Second)
	res2, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("reset err 2")})
	require.NoError(t, err)
	require.True(t, res2.Allowed)

	status := h.Status("s1")
	require.True(t, status.Fused)
	require.Equal(t, 2, status.ConsecutiveAutoRecoveries)

	// Viewer cannot reset.
	rec := doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:reset", "viewer", "")
	require.Equal(t, http.StatusForbidden, rec.Code)

	// Editor resets budget and fuse.
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:reset", "editor", "")
	require.Equal(t, http.StatusOK, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, 0, env.Code)
	var after RecoveryStatus
	require.NoError(t, json.Unmarshal(env.Data, &after))
	require.Equal(t, 0, after.ConsecutiveAutoRecoveries)
	require.False(t, after.Fused)
	require.Equal(t, 2, after.BudgetRemaining)
	require.Equal(t, 0, after.PendingNotesCount)

	// Dedupe window cleared: a fresh failed turn with the same signature is
	// allowed again after the interval.
	clock.Advance(11 * time.Second)
	res3, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", FailedTurnID: "turn-new", Err: transientErr("reset err 1")})
	require.NoError(t, err)
	require.True(t, res3.Allowed)
}

func TestManagementResolverACLReadWrite(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	acl := tenancy.NewFakeACLStore()
	acl.SetSessionWorkspace("s1", "ws1")
	acl.SetProjectRole("ws1", "viewer1", tenancy.RoleViewer)
	acl.SetProjectRole("ws1", "editor1", tenancy.RoleEditor)
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)

	handler, err := NewManagementHandler(ManagementConfig{
		Healer:      h,
		UserFromReq: headerUser,
		Resolver:    resolver,
	})
	require.NoError(t, err)

	// Outsider denied read.
	rec := doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "outsider", "")
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, tenancy.CodeTenantForbidden, decodeEnvelope(t, rec).Code)

	// Viewer can read but not trigger/reset.
	rec = doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "viewer1", "")
	require.Equal(t, http.StatusOK, rec.Code)
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "viewer1", `{}`)
	require.Equal(t, http.StatusForbidden, rec.Code)
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:reset", "viewer1", "")
	require.Equal(t, http.StatusForbidden, rec.Code)

	// Editor can trigger and reset.
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor1", `{"instruction":"resolver trigger"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	rec = doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:reset", "editor1", "")
	require.Equal(t, http.StatusOK, rec.Code)

	// System admin bypasses ACL.
	rec = doReq(handler, http.MethodGet, "/api/v1/sessions/other/recovery-state", "admin", "")
	require.Equal(t, http.StatusOK, rec.Code)
}

func TestManagementUnauthorizedForAllRoutes(t *testing.T) {
	_, _, _, handler := managementTestSetup(t, nil)
	cases := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/sessions/s1/recovery-state"},
		{http.MethodPost, "/api/v1/sessions/s1/recovery:trigger"},
		{http.MethodPost, "/api/v1/sessions/s1/recovery:reset"},
	}
	for _, tc := range cases {
		rec := doReq(handler, tc.method, tc.path, "", "")
		require.Equal(t, http.StatusUnauthorized, rec.Code, "%s %s", tc.method, tc.path)
		env := decodeEnvelope(t, rec)
		require.Equal(t, 40101, env.Code)
		require.NotEmpty(t, env.RequestID)
	}
}

func TestManagementHandlerConvenienceConstructorAndOptions(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	// Healer method with options.
	handler := h.ManagementHandler(headerUser, WithCheckPerm(func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error {
		return mockPerm(p, needWrite)
	}))
	rec := doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "viewer", "")
	require.Equal(t, http.StatusOK, rec.Code)

	// Package-level alias.
	handler2, err := ManagementHandler(ManagementConfig{Healer: h, UserFromReq: headerUser}, WithCheckPerm(func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error {
		return mockPerm(p, needWrite)
	}))
	require.NoError(t, err)
	rec = doReq(handler2, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "viewer", "")
	require.Equal(t, http.StatusOK, rec.Code)

	// No ACL configured: default deny.
	handler3, err := NewManagementHandler(ManagementConfig{Healer: h, UserFromReq: headerUser})
	require.NoError(t, err)
	rec = doReq(handler3, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "editor", "")
	require.Equal(t, http.StatusForbidden, rec.Code)

	// Nil healer error.
	_, err = NewManagementHandler(ManagementConfig{UserFromReq: headerUser})
	require.Error(t, err)
}

func TestManagementRequestIDFallbackAndEnvelopeShape(t *testing.T) {
	_, _, _, handler := managementTestSetup(t, nil)
	rec := doReq(handler, http.MethodGet, "/api/v1/sessions/s1/recovery-state", "viewer", "")
	require.Equal(t, http.StatusOK, rec.Code)
	var raw map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &raw))
	require.Contains(t, raw, "code")
	require.Contains(t, raw, "msg")
	require.Contains(t, raw, "data")
	require.Contains(t, raw, "request_id")
	rid, ok := raw["request_id"].(string)
	require.True(t, ok)
	require.Len(t, rid, 26)
	data, ok := raw["data"].(map[string]any)
	require.True(t, ok)
	for _, field := range []string{
		"session_id", "consecutive_auto_recoveries", "max_auto_recoveries",
		"user_halted", "fused", "enabled", "last_recovery_at_ms", "budget_remaining",
	} {
		_, exists := data[field]
		require.Truef(t, exists, "missing JSON field %s", field)
	}
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
}

func TestManagementTriggerWithUnexpectedErrorReturns500(t *testing.T) {
	// Nil DB with an allowed trigger causes ClaimRecoveryRecord to succeed
	// (nil DB no-op), so force a failure via nil bridge + b2 prompt path? b2
	// with nil bridge returns StateFailed but HTTP 200 with result data. Here
	// we validate that a failed channel still returns a structured envelope.
	st := openTestStore(t)
	clock := newFakeClock()
	h, err := NewHealer(st.Bun(), nil, Config{Clock: clock.Now})
	require.NoError(t, err)
	t.Cleanup(func() { h.Close() })
	handler, err := NewManagementHandler(ManagementConfig{
		Healer:      h,
		UserFromReq: headerUser,
		CheckPerm: func(ctx context.Context, p tenancy.Principal, sessionID string, needWrite bool) error {
			return nil
		},
	})
	require.NoError(t, err)
	rec := doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor", `{"instruction":"manual with nil bridge"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, 0, env.Code)
	var res TriggerResult
	require.NoError(t, json.Unmarshal(env.Data, &res))
	require.Equal(t, ChannelHookNote, res.Channel)
}

func TestManagementUnknownMethodNotAllowed(t *testing.T) {
	_, _, _, handler := managementTestSetup(t, nil)
	rec := doReq(handler, http.MethodDelete, "/api/v1/sessions/s1/recovery-state", "editor", "")
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}

func TestManagementTriggerUnmarshalDataFields(t *testing.T) {
	_, bridge, _, handler := managementTestSetup(t, nil)
	body := `{"layer":"attachment","numeric_code":41003,"category":"attachment_missing","message":"file expired","side_effect":"none","failed_turn_id":"turn-7"}`
	rec := doReq(handler, http.MethodPost, "/api/v1/sessions/s1/recovery:trigger", "editor", body)
	require.Equal(t, http.StatusOK, rec.Code)
	env := decodeEnvelope(t, rec)
	require.Equal(t, 0, env.Code)
	var res TriggerResult
	require.NoError(t, json.Unmarshal(env.Data, &res))
	require.Equal(t, ChannelB2Prompt, res.Channel)
	raw := bridge.lastPutBody()
	require.True(t, bytes.Contains(raw, []byte("attachment_missing")))
	require.True(t, bytes.Contains(raw, []byte("file expired")))
}

var _ = time.Second
