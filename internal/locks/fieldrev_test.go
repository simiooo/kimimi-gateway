package locks

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestApplyFieldChangeDifferentFieldsRunConcurrently(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	modelEntered := make(chan struct{})
	thinkingEntered := make(chan struct{})
	var modelResult, thinkingResult FieldChangeResult
	var modelErr, thinkingErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		modelResult, modelErr = m.ApplyFieldChange(ctx, FieldChangeRequest{
			SessionID: "s1", Field: "model", TargetValue: "kimi-k2.5", WriterUserID: "u1", ExpectedFieldRev: 0,
		}, func(ctx context.Context) error {
			close(modelEntered)
			select {
			case <-thinkingEntered:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	go func() {
		defer wg.Done()
		thinkingResult, thinkingErr = m.ApplyFieldChange(ctx, FieldChangeRequest{
			SessionID: "s1", Field: "thinking", TargetValue: "high", WriterUserID: "u2", ExpectedFieldRev: 0,
		}, func(ctx context.Context) error {
			close(thinkingEntered)
			select {
			case <-modelEntered:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	wg.Wait()
	if modelErr != nil || thinkingErr != nil {
		t.Fatalf("different fields should run concurrently: modelErr=%v thinkingErr=%v", modelErr, thinkingErr)
	}
	if !modelResult.Changed || !thinkingResult.Changed {
		t.Fatalf("expected both changes applied: %+v %+v", modelResult, thinkingResult)
	}
	if rev, val := m.GetFieldRev("s1", "model"); rev != 1 || val != "kimi-k2.5" {
		t.Fatalf("unexpected model state: rev=%d val=%q", rev, val)
	}
	if rev, val := m.GetFieldRev("s1", "thinking"); rev != 1 || val != "high" {
		t.Fatalf("unexpected thinking state: rev=%d val=%q", rev, val)
	}
}

func TestApplyFieldChangeSameFieldConflicts(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()

	// Seed rev=1 with writer u0.
	if _, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "model", TargetValue: "old", WriterUserID: "u0", ExpectedFieldRev: 0,
	}, nil); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var applied atomic.Int32
	var conflictErr error
	var conflictMu sync.Mutex
	var applyCalls atomic.Int32
	for i, target := range []struct{ value, user string }{{"modelA", "uA"}, {"modelB", "uB"}} {
		wg.Add(1)
		go func(i int, value, user string) {
			defer wg.Done()
			<-start
			res, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
				SessionID: "s1", Field: "model", TargetValue: value, WriterUserID: user, ExpectedFieldRev: 1,
			}, func(ctx context.Context) error {
				applyCalls.Add(1)
				return nil
			})
			if err == nil {
				if !res.Changed || res.Rev != 2 {
					t.Errorf("unexpected success result: %+v", res)
				}
				applied.Add(1)
			} else {
				conflictMu.Lock()
				conflictErr = err
				conflictMu.Unlock()
			}
		}(i, target.value, target.user)
	}
	close(start)
	wg.Wait()

	if applied.Load() != 1 {
		t.Fatalf("expected exactly 1 applied write, got %d", applied.Load())
	}
	if applyCalls.Load() != 1 {
		t.Fatalf("expected applyFn called once, got %d", applyCalls.Load())
	}
	var fce *FieldConflictError
	if !errors.As(conflictErr, &fce) {
		t.Fatalf("expected FieldConflictError, got %v", conflictErr)
	}
	if fce.ExpectedRev != 1 || fce.CurrentRev != 2 || fce.Field != "model" || fce.SessionID != "s1" {
		t.Fatalf("unexpected conflict fields: %+v", fce)
	}
	if fce.CurrentValue != "modelA" && fce.CurrentValue != "modelB" {
		t.Fatalf("conflict missing current value: %+v", fce)
	}
	if fce.LastWriterID != "uA" && fce.LastWriterID != "uB" {
		t.Fatalf("conflict missing last writer: %+v", fce)
	}
	if fce.TargetValue == fce.CurrentValue {
		t.Fatalf("conflict target should differ from current: %+v", fce)
	}
	if fce.GatewayCode() != 42003 || fce.HTTPStatus() != 409 || fce.Reason() != "FIELD_CONFLICT" {
		t.Fatalf("unexpected code mapping: %d %d %s", fce.GatewayCode(), fce.HTTPStatus(), fce.Reason())
	}
}

func TestApplyFieldChangeIdempotentWhenTargetEqualsCurrent(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	if _, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "model", TargetValue: "kimi-k2.5", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, nil); err != nil {
		t.Fatalf("seed failed: %v", err)
	}
	var calls atomic.Int32
	// Stale expected rev (0 instead of 1) but target already equals current.
	res, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "model", TargetValue: "kimi-k2.5", WriterUserID: "u2", ExpectedFieldRev: 0,
	}, func(ctx context.Context) error {
		calls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("expected idempotent success, got %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("applyFn must not be called for idempotent no-op, got %d", calls.Load())
	}
	if res.Changed {
		t.Fatalf("expected Changed=false")
	}
	if res.Rev != 1 || res.Value != "kimi-k2.5" {
		t.Fatalf("expected unchanged rev/value, got %+v", res)
	}
	rev, val := m.GetFieldRev("s1", "model")
	if rev != 1 || val != "kimi-k2.5" {
		t.Fatalf("rev should not be bumped on idempotent success: rev=%d val=%q", rev, val)
	}
}

func TestApplyFieldChangeApplyErrorReleasesLockWithoutBump(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	boom := errors.New("upstream rejected profile")
	_, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "permission_mode", TargetValue: "auto", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, func(ctx context.Context) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("expected apply error, got %v", err)
	}
	if rev, val := m.GetFieldRev("s1", "permission_mode"); rev != 0 || val != "" {
		t.Fatalf("failed apply must not bump rev: rev=%d val=%q", rev, val)
	}
	// The per-field lock must have been released so a retry succeeds.
	res, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "permission_mode", TargetValue: "auto", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, nil)
	if err != nil || !res.Changed || res.Rev != 1 {
		t.Fatalf("retry after failed apply did not succeed: res=%+v err=%v", res, err)
	}
}

func TestApplyFieldChangeRespectsCallerCtxTimeout(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "plan_mode", TargetValue: "on", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
	// Lock released and rev unchanged; subsequent write works.
	res, err := m.ApplyFieldChange(context.Background(), FieldChangeRequest{
		SessionID: "s1", Field: "plan_mode", TargetValue: "on", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, nil)
	if err != nil || !res.Changed || res.Rev != 1 {
		t.Fatalf("write after timeout failed: res=%+v err=%v", res, err)
	}
}

func TestBumpFieldRevOnUpstreamEventIdempotent(t *testing.T) {
	m := NewManager()
	defer m.Close()
	if rev := m.BumpFieldRevOnUpstreamEvent("s1", "model", "kimi-k2.5"); rev != 1 {
		t.Fatalf("expected rev 1 for first observation, got %d", rev)
	}
	// Repeated identical upstream broadcasts must NOT bump the revision.
	for i := 0; i < 5; i++ {
		if rev := m.BumpFieldRevOnUpstreamEvent("s1", "model", "kimi-k2.5"); rev != 1 {
			t.Fatalf("duplicate upstream event bumped rev to %d", rev)
		}
	}
	if rev := m.BumpFieldRevOnUpstreamEvent("s1", "model", "kimi-k3"); rev != 2 {
		t.Fatalf("changed upstream value should bump rev to 2, got %d", rev)
	}
	if rev, val := m.GetFieldRev("s1", "model"); rev != 2 || val != "kimi-k3" {
		t.Fatalf("unexpected cached state: rev=%d val=%q", rev, val)
	}
	if rev := m.BumpFieldRevOnUpstreamEvent("s1", "unknown", ""); rev != 0 {
		t.Fatalf("empty observation for unknown field should return 0, got %d", rev)
	}
}

func TestCheckAndAcquireFieldWriteLowLevel(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	permit, conflict, err := m.CheckAndAcquireFieldWrite(ctx, "s1", "swarm_mode", 0, "true", "u1")
	if err != nil || conflict != nil || permit == nil {
		t.Fatalf("acquire failed: permit=%v conflict=%v err=%v", permit, conflict, err)
	}
	if permit.AlreadyApplied {
		t.Fatal("fresh field should not be already applied")
	}
	rev1, err := permit.Commit()
	if err != nil || rev1 != 1 {
		t.Fatalf("commit failed: rev=%d err=%v", rev1, err)
	}
	// Commit is idempotent.
	rev2, err := permit.Commit()
	if err != nil || rev2 != 1 {
		t.Fatalf("second commit should be idempotent: rev=%d err=%v", rev2, err)
	}
	permit.Release()

	// Stale rev + different target -> conflict.
	p2, cf2, err := m.CheckAndAcquireFieldWrite(ctx, "s1", "swarm_mode", 0, "false", "u2")
	if err != nil || p2 != nil || cf2 == nil {
		t.Fatalf("expected conflict: p2=%v cf2=%v err=%v", p2, cf2, err)
	}
	if cf2.CurrentRev != 1 || cf2.CurrentValue != "true" || cf2.LastWriterID != "u1" {
		t.Fatalf("conflict lacks writer/version info: %+v", cf2)
	}
	// Release without commit releases the lock and does not bump rev.
	p3, cf3, err := m.CheckAndAcquireFieldWrite(ctx, "s1", "swarm_mode", 1, "false", "u2")
	if err != nil || cf3 != nil || p3 == nil {
		t.Fatalf("acquire for release test failed: %v %v", cf3, err)
	}
	p3.Release()
	if _, err := p3.Commit(); !errors.Is(err, ErrPermitReleased) {
		t.Fatalf("commit after release should fail with ErrPermitReleased, got %v", err)
	}
	if rev, val := m.GetFieldRev("s1", "swarm_mode"); rev != 1 || val != "true" {
		t.Fatalf("released permit must not change state: rev=%d val=%q", rev, val)
	}
	p4, cf4, err := m.CheckAndAcquireFieldWrite(ctx, "s1", "swarm_mode", 1, "false", "u2")
	if err != nil || cf4 != nil || p4 == nil {
		t.Fatalf("lock not released after Release: %v %v", cf4, err)
	}
	p4.Release()
}

func TestFieldChangeEventsAndClosed(t *testing.T) {
	m := NewManager()
	events, unsub := m.Subscribe(32)
	defer unsub()
	ctx := context.Background()
	if _, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "thinking", TargetValue: "medium", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, nil); err != nil {
		t.Fatalf("apply failed: %v", err)
	}
	m.BumpFieldRevOnUpstreamEvent("s1", "thinking", "high")
	var changes []Event
	for _, evt := range drainEvents(events) {
		if evt.Type == EventFieldChanged {
			changes = append(changes, evt)
		}
	}
	if len(changes) != 2 {
		t.Fatalf("expected 2 field change events, got %d", len(changes))
	}
	if changes[0].WriterID != "u1" || changes[0].Value != "medium" {
		t.Fatalf("unexpected first change: %+v", changes[0])
	}
	if changes[1].WriterID != "upstream" || changes[1].Value != "high" {
		t.Fatalf("unexpected upstream change: %+v", changes[1])
	}

	if _, _, err := m.CheckAndAcquireFieldWrite(ctx, "", "model", 0, "x", "u1"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid request, got %v", err)
	}
	m.Close()
	if _, _, err := m.CheckAndAcquireFieldWrite(ctx, "s1", "model", 0, "x", "u1"); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected closed error, got %v", err)
	}
}
