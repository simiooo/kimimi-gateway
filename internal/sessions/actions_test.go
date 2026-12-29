package sessions

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func TestSessionACLPermissionsAndHook(t *testing.T) {
	var accessEvents []string
	var mu sync.Mutex
	env := newTestEnv(t, func(cfg *Config) {
		cfg.Hooks = Hooks{OnAccessChanged: func(sessionID string) {
			mu.Lock()
			accessEvents = append(accessEvents, sessionID)
			mu.Unlock()
		}}
	})
	env.grant("ws1", "alice", tenancy.RoleOwner)
	env.grant("ws1", "bob", tenancy.RoleEditor)
	env.grant("ws1", "carol", tenancy.RoleViewer)
	env.sessionACL("s1", "ws1", "inherited", nil)

	// Project owner can read ACL.
	rec, eb := env.request(http.MethodGet, "/api/v1/sessions/s1/acl", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	acl := mustDecode[SessionAcl](t, eb.Data)
	require.Equal(t, "s1", acl.SessionID)
	require.Equal(t, "inherited", acl.Visibility)
	require.Empty(t, acl.Members)

	// Project editor (not session owner) cannot manage ACL.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/acl", "bob", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, protocol.CodeTenantForbidden, eb.Code)
	rec, eb = env.request(http.MethodPut, "/api/v1/sessions/s1/acl", "bob",
		map[string]any{"visibility": "members", "members": []map[string]any{{"user_id": "bob", "role": "editor"}}})
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, protocol.CodeTenantForbidden, eb.Code)

	// Validation.
	rec, eb = env.request(http.MethodPut, "/api/v1/sessions/s1/acl", "alice",
		map[string]any{"visibility": "bogus"})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, protocol.CodeValidationFailed, eb.Code)
	rec, eb = env.request(http.MethodPut, "/api/v1/sessions/s1/acl", "alice",
		map[string]any{"visibility": "members", "members": []map[string]any{{"user_id": "bob", "role": "owner"}}})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, protocol.CodeValidationFailed, eb.Code)

	// Owner switches session to custom members.
	rec, eb = env.request(http.MethodPut, "/api/v1/sessions/s1/acl", "alice",
		map[string]any{"visibility": "members", "members": []map[string]any{
			{"user_id": "bob", "role": "editor"},
			{"user_id": "carol", "role": "viewer"},
		}})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	acl = mustDecode[SessionAcl](t, eb.Data)
	require.Equal(t, "members", acl.Visibility)
	require.Len(t, acl.Members, 2)
	mu.Lock()
	require.Equal(t, []string{"s1"}, accessEvents)
	mu.Unlock()

	// Session members can now read; dave is denied; carol viewer cannot write.
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodGet && path == "/sessions/s1" {
			return okResp(map[string]any{"id": "s1", "workspace_id": "ws1", "title": "One"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	rec, _ = env.request(http.MethodGet, "/api/v1/sessions/s1", "bob", nil, nil)
	require.Equal(t, 200, rec.Code)
	rec, _ = env.request(http.MethodGet, "/api/v1/sessions/s1", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	rec, _ = env.request(http.MethodPost, "/api/v1/sessions/s1:archive", "carol", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)

	// GET ACL now returns custom members; owner can still manage.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/acl", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	acl = mustDecode[SessionAcl](t, eb.Data)
	require.Equal(t, "members", acl.Visibility)
	require.Len(t, acl.Members, 2)

	// Switching back to inherited clears members.
	rec, _ = env.request(http.MethodPut, "/api/v1/sessions/s1/acl", "alice",
		map[string]any{"visibility": "inherited"})
	require.Equal(t, 200, rec.Code)
	members, err := env.svc.loadSessionMembers(context.Background(), "s1")
	require.NoError(t, err)
	require.Empty(t, members)
}

func TestLifecycleActionsAndCanSendPrompt(t *testing.T) {
	var removed []string
	env := newTestEnv(t, func(cfg *Config) {
		cfg.Hooks = Hooks{OnSessionRemoved: func(sessionID string) { removed = append(removed, sessionID) }}
	})
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	// Give session some local state that delete must clean up.
	_, err := env.svc.upsertReadState(context.Background(), "alice", "s1", 1, 100, 100)
	require.NoError(t, err)

	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodPost && path == "/sessions/s1:archive":
			return okResp(map[string]any{"archived": true}), nil
		case method == http.MethodPost && path == "/sessions/s1:restore":
			return okResp(map[string]any{"id": "s1"}), nil
		case method == http.MethodPost && path == "/sessions/s1:delete":
			return okResp(map[string]any{"deleted": true}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// CanSendPrompt initially true.
	ok, reason, err := env.svc.CanSendPrompt(context.Background(), env.principal("alice"), "s1")
	require.NoError(t, err)
	require.True(t, ok, reason)

	// Archive.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:archive", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, eb.Code)
	ad := mustDecode[SessionActionData](t, eb.Data)
	require.Equal(t, "archive", ad.Action)
	require.NotNil(t, ad.Archived)
	require.True(t, *ad.Archived)
	flags, found, err := env.svc.getFlags(context.Background(), "s1")
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, flags.ArchivedByGateway)

	ok, reason, err = env.svc.CanSendPrompt(context.Background(), env.principal("alice"), "s1")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, "archived", reason)

	// Restore.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:restore", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	ok, _, err = env.svc.CanSendPrompt(context.Background(), env.principal("alice"), "s1")
	require.NoError(t, err)
	require.True(t, ok)

	// Preparing fork rejects sends until expiry.
	require.NoError(t, env.svc.setPreparingFork(context.Background(), "s1", true, env.svc.nowMs()+10000, env.svc.nowMs()))
	ok, reason, err = env.svc.CanSendPrompt(context.Background(), env.principal("alice"), "s1")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, "preparing_fork", reason)
	require.NoError(t, env.svc.setPreparingFork(context.Background(), "s1", true, env.svc.nowMs()-1, env.svc.nowMs()))
	ok, _, err = env.svc.CanSendPrompt(context.Background(), env.principal("alice"), "s1")
	require.NoError(t, err)
	require.True(t, ok)

	// Delete with optional worktree fields.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:delete", "alice",
		map[string]any{"remove_worktree": true, "delete_branch": true}, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	del := mustDecode[SessionActionData](t, eb.Data)
	require.Equal(t, "delete", del.Action)
	require.NotNil(t, del.Deleted)
	require.True(t, *del.Deleted)
	call := env.fake.find(http.MethodPost, "/sessions/s1:delete")
	require.NotNil(t, call)
	require.Equal(t, true, call.RawMap["remove_worktree"])
	require.Equal(t, true, call.RawMap["delete_branch"])
	require.Equal(t, []string{"s1"}, removed)

	// Local ACL / read state cleaned.
	row, err := env.svc.getSessionACLRow(context.Background(), "s1")
	require.NoError(t, err)
	require.False(t, row.Found)
	_, foundRead, err := env.svc.getReadState(context.Background(), "alice", "s1")
	require.NoError(t, err)
	require.False(t, foundRead)
}

func TestLifecycleLeaseConflict(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.grant("ws1", "bob", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	h, cf, err := env.locks.AcquireLease(context.Background(), locks.LeaseRequest{
		Scope: "lifecycle:s1", Kind: locks.SubLifecycle, HolderUserID: "bob", HolderName: "Bob", Action: "delete",
	})
	require.NoError(t, err)
	require.Nil(t, cf)
	defer h.Release()

	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:archive", "alice", nil, nil)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMutationLocked, eb.Code)
	require.Equal(t, "MUTATION_LOCKED", eb.Details["reason"])
	require.Equal(t, "Bob", eb.Details["holder_name"])
	require.Equal(t, "delete", eb.Details["action"])
	require.Equal(t, 0, env.fake.count(http.MethodPost, "/sessions/s1:archive"))
}

func TestCompactIdempotencyAndLock(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	var calls int32
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions/s1:compact" {
			atomic.AddInt32(&calls, 1)
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			return okResp(map[string]any{"accepted_as": "compact", "prompt_id": m["prompt_id"]}), nil
		}
		return okResp(map[string]any{}), nil
	})
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:compact", "alice",
		map[string]any{"prompt_id": "p-compact", "instruction": "summarize"},
		map[string]string{"Idempotency-Key": "compact-key-1"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	cd := mustDecode[CompactData](t, eb.Data)
	require.Equal(t, "compact", cd.AcceptedAs)
	require.Equal(t, "p-compact", cd.PromptID)
	require.Equal(t, int32(1), atomic.LoadInt32(&calls))
	call := env.fake.find(http.MethodPost, "/sessions/s1:compact")
	require.Equal(t, "p-compact", call.RawMap["prompt_id"])
	require.Equal(t, "summarize", call.RawMap["instruction"])
	lease, _, err := env.svc.locks.AcquireLease(context.Background(), locks.LeaseRequest{Scope: "compact:s1", Kind: locks.SubCompact, HolderUserID: "x"})
	require.NoError(t, err)
	lease.Release()

	// Replay same key does not call upstream again.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:compact", "alice",
		map[string]any{"prompt_id": "p-compact", "instruction": "summarize"},
		map[string]string{"Idempotency-Key": "compact-key-1"})
	require.Equal(t, 200, rec.Code)
	cd = mustDecode[CompactData](t, eb.Data)
	require.Equal(t, "p-compact", cd.PromptID)
	require.Equal(t, int32(1), atomic.LoadInt32(&calls))

	// Generated prompt_id is a valid ULID.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:compact", "alice", map[string]any{})
	require.Equal(t, 200, rec.Code)
	cd = mustDecode[CompactData](t, eb.Data)
	require.Len(t, cd.PromptID, 26)

	// Same key different body -> 42002.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:compact", "alice",
		map[string]any{"prompt_id": "p-compact", "instruction": "different"},
		map[string]string{"Idempotency-Key": "compact-key-1"})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeIdempotencyKeyReused, eb.Code)

	// Held compact lease -> 42001.
	held, _, err := env.svc.locks.AcquireLease(context.Background(), locks.LeaseRequest{
		Scope: "compact:s1", Kind: locks.SubCompact, HolderUserID: "bob", HolderName: "Bob", Action: "compact",
	})
	require.NoError(t, err)
	defer held.Release()
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:compact", "alice",
		map[string]any{"prompt_id": "p-compact-2"})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMutationLocked, eb.Code)
}

func TestUndoOptimisticExpectedTurnsConflictAndIdempotency(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	var undoCalls int32
	turnsPayload := map[string]any{
		"turns": []map[string]any{
			{"turn_id": "t1", "ordinal": 0, "turn_number": 1, "turn_number_present": true},
			{"turn_id": "t2", "ordinal": 1, "turn_number": 2},
		},
		"has_more": false,
	}
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions/s1/agents/main/turns"):
			return okResp(turnsPayload), nil
		case method == http.MethodPost && path == "/sessions/s1:undo":
			n := atomic.AddInt32(&undoCalls, 1)
			if n > 1 {
				return errResp(protocol.CodeTurnNotFound, "turn not found"), nil
			}
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			if m["turn_id"] != "t2" {
				return errResp(protocol.CodeTurnNotFound, "bad turn"), nil
			}
			return okResp(map[string]any{"removed_turn_ids": []string{"t2"}}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// expected_turn_ids mismatch -> 409 42003 with latest turns.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:undo", "alice",
		map[string]any{"turn_id": "t2", "expected_turn_ids": []string{"t1"}})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeFieldConflict, eb.Code)
	require.Equal(t, "EXPECTED_TURN_IDS_MISMATCH", eb.Details["reason"])
	require.Equal(t, []any{"t1", "t2"}, eb.Details["latest_turn_ids"])
	require.Equal(t, int32(0), atomic.LoadInt32(&undoCalls))

	// Matching expected_turn_ids succeeds.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:undo", "alice",
		map[string]any{"turn_id": "t2", "expected_turn_ids": []string{"t1", "t2"}},
		map[string]string{"Idempotency-Key": "undo-key-1"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	ud := mustDecode[UndoData](t, eb.Data)
	require.Equal(t, []string{"t2"}, ud.RemovedTurnIDs)
	require.True(t, ud.Trimmed)
	require.Equal(t, int32(1), atomic.LoadInt32(&undoCalls))
	call := env.fake.find(http.MethodPost, "/sessions/s1:undo")
	require.Equal(t, "t2", call.RawMap["turn_id"])

	// Replay same key returns stored response without upstream call.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:undo", "alice",
		map[string]any{"turn_id": "t2", "expected_turn_ids": []string{"t1", "t2"}},
		map[string]string{"Idempotency-Key": "undo-key-1"})
	require.Equal(t, 200, rec.Code)
	ud = mustDecode[UndoData](t, eb.Data)
	require.Equal(t, []string{"t2"}, ud.RemovedTurnIDs)
	require.Equal(t, int32(1), atomic.LoadInt32(&undoCalls))

	// New key with upstream 40421 converges to success empty removed ids.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:undo", "alice",
		map[string]any{"turn_id": "t2"},
		map[string]string{"Idempotency-Key": "undo-key-40421"})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	ud = mustDecode[UndoData](t, eb.Data)
	require.Equal(t, []string{}, ud.RemovedTurnIDs)
	require.False(t, ud.Trimmed)
	require.Equal(t, int32(2), atomic.LoadInt32(&undoCalls))

	// Held history lease conflicts with 42001.
	held, _, err := env.svc.locks.AcquireLease(context.Background(), locks.LeaseRequest{
		Scope: "history:s1", Kind: locks.SubHistory, HolderUserID: "bob", HolderName: "Bob", Action: "undo",
	})
	require.NoError(t, err)
	defer held.Release()
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:undo", "alice",
		map[string]any{"turn_id": "t1"})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMutationLocked, eb.Code)
}

func TestTakeoverAndBtwIdempotency(t *testing.T) {
	var sideChatEvents []string
	env := newTestEnv(t, func(cfg *Config) {
		cfg.Hooks = Hooks{OnSideChatAdded: func(sessionID, agentID, title, createdBy string) {
			sideChatEvents = append(sideChatEvents, sessionID+"|"+agentID+"|"+title+"|"+createdBy)
		}}
	})
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)

	var btwCalls int32
	release := make(chan struct{})
	btwStarted := make(chan struct{}, 1)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodPost && path == "/sessions/s1:takeover":
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			require.Equal(t, "kill_background", m["mode"])
			require.Equal(t, "req-1", m["request_id"])
			return okResp(map[string]any{"taken_over": true, "status": "accepted"}), nil
		case method == http.MethodPost && path == "/sessions/s1:btw":
			atomic.AddInt32(&btwCalls, 1)
			btwStarted <- struct{}{}
			<-release
			return okResp(map[string]any{"agent_id": "btw-agent-1"}), nil
		case method == http.MethodPost && path == "/sessions/s1/agents/btw-agent-1:close":
			return okResp(map[string]any{"closed": true}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// Takeover success.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:takeover", "alice",
		map[string]any{"mode": "kill_background", "request_id": "req-1"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	td := mustDecode[TakeoverData](t, eb.Data)
	require.Equal(t, "s1", td.SessionID)
	require.Equal(t, "accepted", td.Status)
	require.Equal(t, "req-1", td.RequestID)
	// Invalid mode.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:takeover", "alice", map[string]any{"mode": "bogus"})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, protocol.CodeValidationFailed, eb.Code)

	// Concurrent btw with same client_request_id creates one agent.
	var wg sync.WaitGroup
	responses := make([]BtwData, 6)
	codes := make([]int, 6)
	rawBodies := make([]envelopeBody, 6)
	entered := make(chan struct{}, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			entered <- struct{}{}
			rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:btw", "alice",
				map[string]any{"client_request_id": "btw-req-1", "title": "Side"})
			codes[idx] = rec.Code
			rawBodies[idx] = eb
		}(i)
	}
	for i := 0; i < 6; i++ {
		<-entered
	}
	<-btwStarted
	waitFor(t, 2*time.Second, func() bool {
		row, ok, err := env.svc.getSideChat(context.Background(), "alice", "s1", "btw-req-1")
		return err == nil && ok && row.State == "creating"
	})
	close(release)
	wg.Wait()
	require.Equal(t, int32(1), atomic.LoadInt32(&btwCalls))
	for i := range responses {
		require.Equalf(t, 200, codes[i], "worker %d", i)
		responses[i] = mustDecode[BtwData](t, rawBodies[i].Data)
		require.Equal(t, "btw-agent-1", responses[i].AgentID)
		require.Equal(t, "s1", responses[i].SessionID)
	}
	require.Equal(t, []string{"s1|btw-agent-1|Side|alice"}, sideChatEvents)

	// Replay same client_request_id reuses agent without upstream call.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1:btw", "alice",
		map[string]any{"client_request_id": "btw-req-1"})
	require.Equal(t, 200, rec.Code)
	bd := mustDecode[BtwData](t, eb.Data)
	require.Equal(t, "btw-agent-1", bd.AgentID)
	require.Equal(t, int32(1), atomic.LoadInt32(&btwCalls))

	// Close agent.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/btw-agent-1:close", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1/agents/btw-agent-1:close"))
}
