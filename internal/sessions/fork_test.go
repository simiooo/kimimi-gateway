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

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func TestForkCloneIdempotentAndACLCopy(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("src", "ws1", "members", map[string]tenancy.Role{
		"alice": tenancy.RoleEditor, "bob": tenancy.RoleViewer,
	})
	var forkCalls int32
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions?") && strings.Contains(path, "archived=all"):
			return okResp(map[string]any{"items": []map[string]any{}}), nil
		case method == http.MethodGet && path == "/sessions/src":
			return okResp(map[string]any{"id": "src", "workspace_id": "ws1", "title": "Source"}), nil
		case method == http.MethodPost && path == "/sessions/src:fork":
			atomic.AddInt32(&forkCalls, 1)
			return okResp(map[string]any{"id": "new-clone", "workspace_id": "ws1", "title": "Cloned"}), nil
		case method == http.MethodGet && path == "/sessions/new-clone":
			return okResp(map[string]any{"id": "new-clone", "workspace_id": "ws1", "title": "Cloned"}), nil
		}
		return okResp(map[string]any{}), nil
	})

	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "clone", "title": "Cloned"},
		map[string]string{"Idempotency-Key": "fork-clone-1"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, eb.Code)
	fd := mustDecode[ForkSessionData](t, eb.Data)
	require.Equal(t, "completed", fd.State)
	require.Equal(t, "clone", fd.Mode)
	require.Equal(t, "new-clone", fd.NewSessionID)
	require.Nil(t, fd.Trimmed)
	require.NotEmpty(t, fd.JobID)
	require.Equal(t, int32(1), atomic.LoadInt32(&forkCalls))

	call := env.fake.find(http.MethodPost, "/sessions/src:fork")
	require.NotNil(t, call)
	require.NotContains(t, call.RawMap, "turn_index")
	require.Equal(t, "Cloned", call.RawMap["title"])
	md, _ := call.RawMap["metadata"].(map[string]any)
	require.Equal(t, "fork-clone-1", md["_gateway_fork_key"])
	require.Equal(t, "src", md["_gateway_fork_source"])

	// ACL mode and members copied to the new session.
	row, err := env.svc.getSessionACLRow(context.Background(), "new-clone")
	require.NoError(t, err)
	require.True(t, row.Found)
	require.Equal(t, "members", row.Mode)
	require.Equal(t, "ws1", row.WorkspaceID)
	members, err := env.svc.loadSessionMembers(context.Background(), "new-clone")
	require.NoError(t, err)
	ids := map[string]string{}
	for _, m := range members {
		ids[m.UserID] = m.Role
	}
	require.Equal(t, map[string]string{"alice": "editor", "bob": "viewer"}, ids)
	parent, forkedFrom, _, found, err := env.svc.getSessionMetaExt(context.Background(), "new-clone")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "src", parent)
	require.Equal(t, "", forkedFrom)

	// Replay same key returns the same new session without re-forking.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "clone", "title": "Cloned"},
		map[string]string{"Idempotency-Key": "fork-clone-1"})
	require.Equal(t, 200, rec.Code)
	fd2 := mustDecode[ForkSessionData](t, eb.Data)
	require.Equal(t, "new-clone", fd2.NewSessionID)
	require.Equal(t, int32(1), atomic.LoadInt32(&forkCalls))
	// Happy path does not need the crash-recovery marker list scan.
	for _, c := range env.fake.snapshot() {
		if strings.HasPrefix(c.Path, "/sessions?") {
			t.Fatalf("unexpected marker scan on fresh fork: %s", c.Path)
		}
	}

	// Missing Idempotency-Key -> 40001.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice", map[string]any{"mode": "clone"})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, protocol.CodeValidationFailed, eb.Code)
	// Reused key with different body -> 42002.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "clone", "title": "Other"},
		map[string]string{"Idempotency-Key": "fork-clone-1"})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeIdempotencyKeyReused, eb.Code)
}

func TestForkAfterResolvesTurnIndex(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("src", "ws1", "inherited", nil)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions?") && strings.Contains(path, "archived=all"):
			return okResp(map[string]any{"items": []map[string]any{}}), nil
		case method == http.MethodGet && path == "/sessions/src":
			return okResp(map[string]any{"id": "src", "workspace_id": "ws1"}), nil
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions/src/agents/main/turns"):
			return okResp(map[string]any{
				"turns": []map[string]any{
					{"turn_id": "t1", "ordinal": 0, "turn_number": 1, "items": []any{}},
					{"turn_id": "t2", "ordinal": 1, "turn_number": 5, "items": []any{}},
				},
				"has_more": false,
			}), nil
		case method == http.MethodPost && path == "/sessions/src:fork":
			return okResp(map[string]any{"id": "new-after", "workspace_id": "ws1"}), nil
		case method == http.MethodGet && path == "/sessions/new-after":
			return okResp(map[string]any{"id": "new-after", "workspace_id": "ws1"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "fork_after", "turn_id": "t2"},
		map[string]string{"Idempotency-Key": "fork-after-1"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	fd := mustDecode[ForkSessionData](t, eb.Data)
	require.Equal(t, "completed", fd.State)
	require.Equal(t, "fork_after", fd.Mode)
	require.Equal(t, "new-after", fd.NewSessionID)
	require.Equal(t, "t2", fd.ForkedFromTurnID)
	require.Nil(t, fd.Trimmed)
	call := env.fake.find(http.MethodPost, "/sessions/src:fork")
	require.NotNil(t, call)
	require.Equal(t, float64(5), call.RawMap["turn_index"])

	// Missing turn_id for fork_after -> 40001.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "fork_after"},
		map[string]string{"Idempotency-Key": "fork-after-missing"})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, protocol.CodeValidationFailed, eb.Code)

	// Unknown turn_id -> upstream 40421 surfaces as 404.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "fork_after", "turn_id": "missing"},
		map[string]string{"Idempotency-Key": "fork-after-404"})
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	require.Equal(t, protocol.CodeTurnNotFound, eb.Code)
}

func TestForkToEditPreparingUndoSeedAndDegrade(t *testing.T) {
	var (
		seedCalls   []string
		seedChecked bool
		seedSawPrep bool
		envRef      *testEnv
	)
	env := newTestEnv(t, func(cfg *Config) {
		cfg.SeedDraft = func(ctx context.Context, sessionID, userID, text string) error {
			seedCalls = append(seedCalls, sessionID+"|"+userID+"|"+text)
			if envRef != nil {
				ok, reason, err := envRef.svc.CanSendPrompt(ctx, envRef.principal("alice"), sessionID)
				seedChecked = true
				if err == nil && !ok && reason == "preparing_fork" {
					seedSawPrep = true
				}
			}
			return nil
		}
	})
	envRef = env
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("src", "ws1", "inherited", nil)

	undoCode := 0
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions?") && strings.Contains(path, "archived=all"):
			return okResp(map[string]any{"items": []map[string]any{}}), nil
		case method == http.MethodGet && path == "/sessions/src":
			return okResp(map[string]any{"id": "src", "workspace_id": "ws1"}), nil
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions/src/agents/main/turns"):
			return okResp(map[string]any{
				"turns": []map[string]any{
					{"turn_id": "t1", "ordinal": 0, "turn_number": 1, "items": []any{}},
					{"turn_id": "t2", "ordinal": 1, "turn_number": 2, "items": []any{
						map[string]any{"type": "user_message", "text": "hello prompt"},
					}},
				},
				"has_more": false,
			}), nil
		case method == http.MethodPost && path == "/sessions/src:fork":
			return okResp(map[string]any{"id": "new-edit", "workspace_id": "ws1"}), nil
		case method == http.MethodPost && path == "/sessions/new-edit:undo":
			if undoCode == protocol.CodeSessionUndoUnavailable {
				return errResp(protocol.CodeSessionUndoUnavailable, "undo unavailable"), nil
			}
			return okResp(map[string]any{"removed_turn_ids": []string{"t2"}}), nil
		case method == http.MethodGet && path == "/sessions/new-edit":
			return okResp(map[string]any{"id": "new-edit", "workspace_id": "ws1", "title": "Edit"}), nil
		}
		return okResp(map[string]any{}), nil
	})

	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "fork_to_edit", "turn_id": "t2"},
		map[string]string{"Idempotency-Key": "fork-edit-1"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	fd := mustDecode[ForkSessionData](t, eb.Data)
	require.Equal(t, "completed", fd.State)
	require.Equal(t, "fork_to_edit", fd.Mode)
	require.Equal(t, "new-edit", fd.NewSessionID)
	require.NotNil(t, fd.Trimmed)
	require.True(t, *fd.Trimmed)
	require.Equal(t, "t2", fd.ForkedFromTurnID)
	require.Equal(t, []string{"new-edit|alice|hello prompt"}, seedCalls)
	require.True(t, seedChecked)
	require.True(t, seedSawPrep, "preparing_fork must reject sends while seeding")
	// Undo was called on the new session with turn_id.
	undoCall := env.fake.find(http.MethodPost, "/sessions/new-edit:undo")
	require.NotNil(t, undoCall)
	require.Equal(t, "t2", undoCall.RawMap["turn_id"])
	// After completion preparing flag is cleared and sends are allowed.
	ok, _, err := env.svc.CanSendPrompt(context.Background(), env.principal("alice"), "new-edit")
	require.NoError(t, err)
	require.True(t, ok)
	row, _, err := env.svc.getForkOp(context.Background(), "alice", "fork-edit-1")
	require.NoError(t, err)
	require.Equal(t, "done", row.State)
	require.True(t, row.SeedApplied)
	require.Equal(t, "hello prompt", row.SeedText)
	parent, forkedFrom, _, found, err := env.svc.getSessionMetaExt(context.Background(), "new-edit")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "src", parent)
	require.Equal(t, "t2", forkedFrom)

	// 40911 degrades trimmed=false without failing.
	undoCode = protocol.CodeSessionUndoUnavailable
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
		map[string]any{"mode": "fork_to_edit", "turn_id": "t2"},
		map[string]string{"Idempotency-Key": "fork-edit-degrade"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	fd = mustDecode[ForkSessionData](t, eb.Data)
	require.Equal(t, "completed", fd.State)
	require.NotNil(t, fd.Trimmed)
	require.False(t, *fd.Trimmed)
	require.Len(t, seedCalls, 2)
	_ = json.Valid(eb.Data)
}

func TestForkConcurrentSameKeyAndAsync202(t *testing.T) {
	t.Run("concurrent same key", func(t *testing.T) {
		env := newTestEnv(t, nil)
		env.grant("ws1", "alice", tenancy.RoleEditor)
		env.sessionACL("src", "ws1", "inherited", nil)
		release := make(chan struct{})
		started := make(chan struct{}, 1)
		var forkCalls int32
		env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
			switch {
			case method == http.MethodGet && strings.HasPrefix(path, "/sessions?") && strings.Contains(path, "archived=all"):
				return okResp(map[string]any{"items": []map[string]any{}}), nil
			case method == http.MethodGet && path == "/sessions/src":
				return okResp(map[string]any{"id": "src", "workspace_id": "ws1"}), nil
			case method == http.MethodPost && path == "/sessions/src:fork":
				atomic.AddInt32(&forkCalls, 1)
				started <- struct{}{}
				<-release
				return okResp(map[string]any{"id": "new-conc", "workspace_id": "ws1"}), nil
			case method == http.MethodGet && path == "/sessions/new-conc":
				return okResp(map[string]any{"id": "new-conc", "workspace_id": "ws1"}), nil
			}
			return okResp(map[string]any{}), nil
		})
		const workers = 8
		var wg sync.WaitGroup
		codes := make([]int, workers)
		bodies := make([]envelopeBody, workers)
		entered := make(chan struct{}, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				entered <- struct{}{}
				rec, eb := env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
					map[string]any{"mode": "clone"},
					map[string]string{"Idempotency-Key": "fork-conc"})
				codes[idx] = rec.Code
				bodies[idx] = eb
			}(i)
		}
		for i := 0; i < workers; i++ {
			<-entered
		}
		<-started
		waitFor(t, 2*time.Second, func() bool {
			row, ok, err := env.svc.getForkOp(context.Background(), "alice", "fork-conc")
			return err == nil && ok && row.Step == forkStepForking
		})
		close(release)
		wg.Wait()
		require.Equal(t, int32(1), atomic.LoadInt32(&forkCalls))
		for i := 0; i < workers; i++ {
			require.Equalf(t, 200, codes[i], "worker %d", i)
			fd := mustDecode[ForkSessionData](t, bodies[i].Data)
			require.Equal(t, "new-conc", fd.NewSessionID)
		}
	})

	t.Run("202 timeout replays same job_id", func(t *testing.T) {
		env := newTestEnv(t, func(cfg *Config) {
			cfg.ForkSyncWait = 60 * time.Millisecond
		})
		env.grant("ws1", "alice", tenancy.RoleEditor)
		env.sessionACL("src", "ws1", "inherited", nil)
		release := make(chan struct{})
		started := make(chan struct{}, 1)
		var forkCalls int32
		env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
			switch {
			case method == http.MethodGet && strings.HasPrefix(path, "/sessions?") && strings.Contains(path, "archived=all"):
				return okResp(map[string]any{"items": []map[string]any{}}), nil
			case method == http.MethodGet && path == "/sessions/src":
				return okResp(map[string]any{"id": "src", "workspace_id": "ws1"}), nil
			case method == http.MethodPost && path == "/sessions/src:fork":
				atomic.AddInt32(&forkCalls, 1)
				started <- struct{}{}
				<-release
				return okResp(map[string]any{"id": "new-async", "workspace_id": "ws1"}), nil
			case method == http.MethodGet && path == "/sessions/new-async":
				return okResp(map[string]any{"id": "new-async", "workspace_id": "ws1"}), nil
			}
			return okResp(map[string]any{}), nil
		})
		rec, eb := env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
			map[string]any{"mode": "clone"}, map[string]string{"Idempotency-Key": "fork-async"})
		<-started
		require.Equalf(t, http.StatusAccepted, rec.Code, rec.Body.String())
		acc := mustDecode[ForkSessionAcceptedData](t, eb.Data)
		require.Equal(t, "dispatching", acc.State)
		require.Equal(t, "clone", acc.Mode)
		require.NotEmpty(t, acc.JobID)

		rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
			map[string]any{"mode": "clone"}, map[string]string{"Idempotency-Key": "fork-async"})
		require.Equal(t, http.StatusAccepted, rec.Code)
		acc2 := mustDecode[ForkSessionAcceptedData](t, eb.Data)
		require.Equal(t, acc.JobID, acc2.JobID)

		close(release)
		waitFor(t, 2*time.Second, func() bool {
			row, ok, err := env.svc.getForkOp(context.Background(), "alice", "fork-async")
			return err == nil && ok && row.State == "done"
		})
		rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice",
			map[string]any{"mode": "clone"}, map[string]string{"Idempotency-Key": "fork-async"})
		require.Equal(t, 200, rec.Code)
		fd := mustDecode[ForkSessionData](t, eb.Data)
		require.Equal(t, "new-async", fd.NewSessionID)
		require.Equal(t, int32(1), atomic.LoadInt32(&forkCalls))
	})
}

func TestResumePendingForksFromCheckpoint(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("src", "ws1", "members", map[string]tenancy.Role{"alice": tenancy.RoleEditor})
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions/src/agents/main/turns"):
			return okResp(map[string]any{"turns": []map[string]any{{"turn_id": "t2", "ordinal": 1}}, "has_more": false}), nil
		case method == http.MethodPost && path == "/sessions/new-resumed:undo":
			return okResp(map[string]any{"removed_turn_ids": []string{"t2"}}), nil
		case method == http.MethodGet && path == "/sessions/new-resumed":
			return okResp(map[string]any{"id": "new-resumed", "workspace_id": "ws1"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	now := env.svc.nowMs()
	_, err := env.st.SQLDB().ExecContext(context.Background(),
		`INSERT INTO fork_operations
		 (user_id, idempotency_key, request_hash, source_session_id, mode, turn_id, turn_index, workspace_id, new_session_id, step, state, seed_text, job_id, forked_from_turn_id, driver_token, driver_until_ms, created_at_ms, updated_at_ms)
		 VALUES ('alice', 'resume-key', 'h', 'src', 'fork_to_edit', 't2', 1, 'ws1', 'new-resumed', 'forked', 'running', 'seed text', 'job-resume', 't2', 'stale-driver', ?, ?, ?)`,
		now+60000, now, now)
	require.NoError(t, err)

	count, err := env.svc.ResumePendingForks(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, count)
	waitFor(t, 2*time.Second, func() bool {
		row, ok, err := env.svc.getForkOp(context.Background(), "alice", "resume-key")
		return err == nil && ok && row.State == "done"
	})
	require.Equal(t, 0, env.fake.count(http.MethodPost, "/sessions/src:fork"), "must reuse persisted new_session_id")
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions/new-resumed:undo"))
	row, _, err := env.svc.getForkOp(context.Background(), "alice", "resume-key")
	require.NoError(t, err)
	fd := mustDecode[ForkSessionData](t, json.RawMessage(row.ResponseJSON))
	require.Equal(t, "new-resumed", fd.NewSessionID)
	require.NotNil(t, fd.Trimmed)
	require.True(t, *fd.Trimmed)
	aclRow, err := env.svc.getSessionACLRow(context.Background(), "new-resumed")
	require.NoError(t, err)
	require.True(t, aclRow.Found)
	require.Equal(t, "members", aclRow.Mode)
}

func TestResumePendingForkMarkerFallback(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("src", "ws1", "inherited", nil)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && strings.HasPrefix(path, "/sessions?"):
			q := queryOf(path)
			require.Equal(t, "ws1", q.Get("workspace_id"))
			return okResp(map[string]any{"items": []map[string]any{
				{"id": "new-marker", "workspace_id": "ws1", "metadata": map[string]any{
					"_gateway_fork_key":    "marker-key",
					"_gateway_fork_source": "src",
				}},
			}}), nil
		case method == http.MethodGet && path == "/sessions/new-marker":
			return okResp(map[string]any{"id": "new-marker", "workspace_id": "ws1"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	now := env.svc.nowMs()
	_, err := env.st.SQLDB().ExecContext(context.Background(),
		`INSERT INTO fork_operations
		 (user_id, idempotency_key, request_hash, source_session_id, mode, workspace_id, step, state, job_id, created_at_ms, updated_at_ms)
		 VALUES ('alice', 'marker-key', 'h', 'src', 'clone', 'ws1', 'forking', 'running', 'job-marker', ?, ?)`,
		now, now)
	require.NoError(t, err)
	count, err := env.svc.ResumePendingForks(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, count)
	waitFor(t, 2*time.Second, func() bool {
		row, ok, err := env.svc.getForkOp(context.Background(), "alice", "marker-key")
		return err == nil && ok && row.State == "done"
	})
	require.Equal(t, 0, env.fake.count(http.MethodPost, "/sessions/src:fork"))
	row, _, err := env.svc.getForkOp(context.Background(), "alice", "marker-key")
	require.NoError(t, err)
	require.Equal(t, "new-marker", row.NewSessionID)
}

func TestForkFailedRetryUsesSameRow(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("src", "ws1", "inherited", nil)
	var forkCalls int32
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && path == "/sessions/src":
			return okResp(map[string]any{"id": "src", "workspace_id": "ws1"}), nil
		case method == http.MethodPost && path == "/sessions/src:fork":
			if atomic.AddInt32(&forkCalls, 1) == 1 {
				return errResp(protocol.CodeHostUnavailable, "fork failed"), nil
			}
			return okResp(map[string]any{"id": "new-retry", "workspace_id": "ws1"}), nil
		case method == http.MethodGet && path == "/sessions/new-retry":
			return okResp(map[string]any{"id": "new-retry", "workspace_id": "ws1"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	req := map[string]any{"mode": "clone"}
	headers := map[string]string{"Idempotency-Key": "fork-retry"}
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice", req, headers)
	require.GreaterOrEqual(t, rec.Code, 500)
	require.Equal(t, protocol.CodeHostUnavailable, eb.Code)
	row, ok, err := env.svc.getForkOp(context.Background(), "alice", "fork-retry")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "failed", row.State)

	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/src:fork", "alice", req, headers)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	fd := mustDecode[ForkSessionData](t, eb.Data)
	require.Equal(t, "new-retry", fd.NewSessionID)
	require.Equal(t, int32(2), atomic.LoadInt32(&forkCalls))
	row2, _, err := env.svc.getForkOp(context.Background(), "alice", "fork-retry")
	require.NoError(t, err)
	require.Equal(t, "done", row2.State)
	require.Equal(t, row.JobID, row2.JobID)
}
