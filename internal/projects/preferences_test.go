package projects

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func seedSessionVisibility(t *testing.T, env *testEnv, sessionID, workspaceID string) {
	t.Helper()
	require.NoError(t, env.acl.UpsertSessionACL(context.Background(), sessionID, workspaceID, "inherited", env.now.Load()))
}

func TestGetUIPreferencesFiltersInvisiblePinnedSessions(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.grant("wd_a", "alice", tenancy.RoleViewer)
	seedSessionVisibility(t, env, "s_visible", "wd_a")
	// s_private belongs to bob's claimed workspace; s_unknown has no ACL.
	env.grant("wd_b", "bob", tenancy.RoleOwner)
	seedSessionVisibility(t, env, "s_private", "wd_b")
	// A session with custom members ACL hides the project viewer too.
	require.NoError(t, env.acl.UpsertSessionACL(ctx, "s_custom", "wd_a", "members", env.now.Load()))
	require.NoError(t, env.acl.SetSessionMember(ctx, "s_custom", "bob", tenancy.RoleEditor))

	env.fake.mu.Lock()
	env.fake.prefsRevision = 7
	env.fake.prefsValues = map[string]any{
		"sidebar.pinned_sessions":    []any{"s_visible", "s_private", "s_unknown", "s_custom"},
		"composer.running_send_mode": "steer",
		"other.key":                  "keep",
	}
	env.fake.mu.Unlock()

	prefs, err := env.svc.GetUIPreferences(ctx, memberPrincipal("alice"))
	require.NoError(t, err)
	require.Equal(t, 7, prefs.Revision)
	var pinned []string
	require.NoError(t, json.Unmarshal(prefs.Values["sidebar.pinned_sessions"], &pinned))
	require.Equal(t, []string{"s_visible"}, pinned)
	require.JSONEq(t, `"steer"`, string(prefs.Values["composer.running_send_mode"]))
	require.JSONEq(t, `"keep"`, string(prefs.Values["other.key"]))

	// Bob sees his private session and custom-ACL session, not s_visible.
	prefsBob, err := env.svc.GetUIPreferences(ctx, memberPrincipal("bob"))
	require.NoError(t, err)
	var pinnedBob []string
	require.NoError(t, json.Unmarshal(prefsBob.Values["sidebar.pinned_sessions"], &pinnedBob))
	require.ElementsMatch(t, []string{"s_private", "s_custom"}, pinnedBob)

	// Admin bypasses ACL and sees every pinned id.
	prefsAdmin, err := env.svc.GetUIPreferences(ctx, adminPrincipal("admin"))
	require.NoError(t, err)
	var pinnedAdmin []string
	require.NoError(t, json.Unmarshal(prefsAdmin.Values["sidebar.pinned_sessions"], &pinnedAdmin))
	require.Equal(t, []string{"s_visible", "s_private", "s_unknown", "s_custom"}, pinnedAdmin)
}

func TestGetUIPreferencesObjectFormAndMalformedPinned(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.grant("wd_a", "alice", tenancy.RoleViewer)
	seedSessionVisibility(t, env, "s_visible", "wd_a")
	env.grant("wd_b", "bob", tenancy.RoleOwner)
	seedSessionVisibility(t, env, "s_private", "wd_b")

	env.fake.mu.Lock()
	env.fake.prefsRevision = 2
	env.fake.prefsValues = map[string]any{
		"sidebar.pinned_sessions": []any{
			map[string]any{"session_id": "s_visible", "title": "ok"},
			map[string]any{"session_id": "s_private", "title": "secret"},
			map[string]any{"id": "s_visible"},
		},
	}
	env.fake.mu.Unlock()

	prefs, err := env.svc.GetUIPreferences(ctx, memberPrincipal("alice"))
	require.NoError(t, err)
	var items []map[string]any
	require.NoError(t, json.Unmarshal(prefs.Values["sidebar.pinned_sessions"], &items))
	require.Len(t, items, 2)
	for _, it := range items {
		require.NotEqual(t, "s_private", it["session_id"])
	}

	// Malformed value is collapsed to an empty array without leaking.
	env.fake.mu.Lock()
	env.fake.prefsValues["sidebar.pinned_sessions"] = "not-a-list"
	env.fake.mu.Unlock()
	prefs, err = env.svc.GetUIPreferences(ctx, memberPrincipal("alice"))
	require.NoError(t, err)
	require.JSONEq(t, `[]`, string(prefs.Values["sidebar.pinned_sessions"]))
}

func TestPatchUIPreferencesPinnedArrayValueRejected(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.grant("wd_a", "alice", tenancy.RoleViewer)
	seedSessionVisibility(t, env, "s_visible", "wd_a")

	cases := []UIPreferenceOp{
		{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`["s_visible"]`)},
		{Op: "remove", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`["s_visible"]`)},
		{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`123`)},
		{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`""`)},
		{Op: "add", Key: "sidebar.pinned_sessions"},
		{Op: "set", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_visible"`)},
		{Op: "unset", Key: "sidebar.pinned_sessions"},
	}
	for _, op := range cases {
		_, err := env.svc.PatchUIPreferences(ctx, memberPrincipal("alice"), PatchUIPreferencesRequest{Ops: []UIPreferenceOp{op}})
		require.Errorf(t, err, "op %+v should be rejected", op)
		require.ErrorIs(t, err, ErrUIPreferenceTypeMismatch)
	}
	require.Equal(t, 0, env.fake.prefsPatchCallCount)
}

func TestPatchUIPreferencesPinnedPrivateIgnoredAndVisiblePassThrough(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.grant("wd_a", "alice", tenancy.RoleViewer)
	seedSessionVisibility(t, env, "s_visible", "wd_a")
	env.grant("wd_b", "bob", tenancy.RoleOwner)
	seedSessionVisibility(t, env, "s_private", "wd_b")
	env.fake.mu.Lock()
	env.fake.prefsRevision = 5
	env.fake.prefsValues = map[string]any{"sidebar.pinned_sessions": []any{}}
	env.fake.mu.Unlock()

	// Only an invisible op: ignored, upstream PATCH is not called, revision read from GET.
	res, err := env.svc.PatchUIPreferences(ctx, memberPrincipal("alice"), PatchUIPreferencesRequest{
		Ops: []UIPreferenceOp{{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_private"`)}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res.IgnoredOps)
	require.Equal(t, 5, res.Revision)
	require.Empty(t, res.Changed)
	require.Equal(t, 0, env.fake.prefsPatchCallCount)

	// Mixed ops: only visible add is forwarded; invisible add/remove are ignored.
	res, err = env.svc.PatchUIPreferences(ctx, memberPrincipal("alice"), PatchUIPreferencesRequest{
		ClientID: "client-1",
		Ops: []UIPreferenceOp{
			{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_visible"`)},
			{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_private"`)},
			{Op: "remove", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_private"`)},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 2, res.IgnoredOps)
	require.Equal(t, 1, env.fake.prefsPatchCallCount)
	require.Equal(t, 6, res.Revision)

	env.fake.mu.Lock()
	body := env.fake.prefsPatchBodies[0]
	env.fake.mu.Unlock()
	require.Equal(t, "client-1", body["client_id"])
	ops, ok := body["ops"].([]any)
	require.True(t, ok)
	require.Len(t, ops, 1)
	op0 := ops[0].(map[string]any)
	require.Equal(t, "add", op0["op"])
	require.Equal(t, "sidebar.pinned_sessions", op0["key"])
	// Value stays a single JSON string, never an array.
	require.Equal(t, "s_visible", op0["value"])

	// Visible remove is allowed too.
	res, err = env.svc.PatchUIPreferences(ctx, memberPrincipal("alice"), PatchUIPreferencesRequest{
		Ops: []UIPreferenceOp{{Op: "remove", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_visible"`)}},
	})
	require.NoError(t, err)
	require.Zero(t, res.IgnoredOps)
	require.Equal(t, 2, env.fake.prefsPatchCallCount)

	// Visible add for bob's own session passes for bob.
	_, err = env.svc.PatchUIPreferences(ctx, memberPrincipal("bob"), PatchUIPreferencesRequest{
		Ops: []UIPreferenceOp{{Op: "add", Key: "sidebar.pinned_sessions", Value: json.RawMessage(`"s_private"`)}},
	})
	require.NoError(t, err)
	require.Equal(t, 3, env.fake.prefsPatchCallCount)
}

func TestPatchUIPreferencesScalarFlagRules(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")

	// running_send_mode set with string value allowed and preserved as string.
	res, err := env.svc.PatchUIPreferences(ctx, alice, PatchUIPreferencesRequest{
		Ops: []UIPreferenceOp{{Op: "set", Key: "composer.running_send_mode", Value: json.RawMessage(`"steer"`)}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res.Revision)
	env.fake.mu.Lock()
	body := env.fake.prefsPatchBodies[0]
	stored := env.fake.prefsValues["composer.running_send_mode"]
	env.fake.mu.Unlock()
	ops := body["ops"].([]any)
	require.Equal(t, "steer", ops[0].(map[string]any)["value"])
	require.Equal(t, "steer", stored)

	// Wrong op/type for scalar/flag keys rejected with 40942 style error.
	badOps := []UIPreferenceOp{
		{Op: "add", Key: "composer.running_send_mode", Value: json.RawMessage(`"steer"`)},
		{Op: "set", Key: "composer.running_send_mode", Value: json.RawMessage(`123`)},
		{Op: "set", Key: "composer.running_send_mode"},
		{Op: "set", Key: "notice.running_send_steer_tip_dismissed", Value: json.RawMessage(`"1"`)},
		{Op: "add", Key: "notice.running_send_steer_tip_dismissed", Value: json.RawMessage(`true`)},
		{Op: "set", Key: "sidebar.view_mode", Value: json.RawMessage(`{"a":1}`)},
		{Op: "set", Key: "sidebar.view_mode", Value: json.RawMessage(`["a"]`)},
		{Op: "set_field", Key: "sidebar.view_mode", Field: "x", Value: json.RawMessage(`1`)},
	}
	for _, op := range badOps {
		_, err := env.svc.PatchUIPreferences(ctx, alice, PatchUIPreferencesRequest{Ops: []UIPreferenceOp{op}})
		require.Errorf(t, err, "op %+v should be rejected", op)
		require.ErrorIs(t, err, ErrUIPreferenceTypeMismatch)
	}
	require.Equal(t, 1, env.fake.prefsPatchCallCount)

	// Flag set bool + unset pass through.
	_, err = env.svc.PatchUIPreferences(ctx, alice, PatchUIPreferencesRequest{Ops: []UIPreferenceOp{
		{Op: "set", Key: "notice.running_send_steer_tip_dismissed", Value: json.RawMessage(`true`)},
		{Op: "unset", Key: "notice.cli_session_import_dismissed"},
		{Op: "set", Key: "sidebar.view_mode", Value: json.RawMessage(`"compact"`)},
	}})
	require.NoError(t, err)
	require.Equal(t, 2, env.fake.prefsPatchCallCount)
	env.fake.mu.Lock()
	flagVal, _ := env.fake.prefsValues["notice.running_send_steer_tip_dismissed"].(bool)
	env.fake.mu.Unlock()
	require.True(t, flagVal)
}

func TestPatchUIPreferencesForbiddenKeysAndValidation(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")

	_, err := env.svc.PatchUIPreferences(ctx, alice, PatchUIPreferencesRequest{})
	require.ErrorIs(t, err, ErrInvalidInput)

	for _, key := range []string{
		"sidebar.hidden_workspace_ids",
		"sidebar.workspace_recency_floor",
		"auth.secret",
		"unknown.key",
		"",
	} {
		_, err := env.svc.PatchUIPreferences(ctx, alice, PatchUIPreferencesRequest{
			Ops: []UIPreferenceOp{{Op: "set", Key: key, Value: json.RawMessage(`"x"`)}},
		})
		require.Errorf(t, err, "key %q must be forbidden", key)
		require.ErrorIs(t, err, ErrUIPreferenceKeyForbidden)
	}
	require.Equal(t, 0, env.fake.prefsPatchCallCount)

	// Unknown op name rejected as type mismatch.
	_, err = env.svc.PatchUIPreferences(ctx, alice, PatchUIPreferencesRequest{
		Ops: []UIPreferenceOp{{Op: "merge", Key: "composer.running_send_mode", Value: json.RawMessage(`"steer"`)}},
	})
	require.ErrorIs(t, err, ErrUIPreferenceTypeMismatch)
	require.Equal(t, 0, env.fake.prefsPatchCallCount)
}

func TestGetUIPreferencesEmptyValues(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.fake.mu.Lock()
	env.fake.prefsRevision = 0
	env.fake.prefsValues = map[string]any{}
	env.fake.mu.Unlock()
	prefs, err := env.svc.GetUIPreferences(ctx, memberPrincipal("alice"))
	require.NoError(t, err)
	require.Equal(t, 0, prefs.Revision)
	require.NotNil(t, prefs.Values)
	require.Empty(t, prefs.Values)
}
