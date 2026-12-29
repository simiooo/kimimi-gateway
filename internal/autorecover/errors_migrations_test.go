package autorecover

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationsApplyAndIncludeAutorecoverTables(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	// RunMigrations is idempotent.
	require.NoError(t, store.RunMigrations(ctx, st))
	require.NoError(t, store.RunMigrations(ctx, st))
	for _, table := range []string{"recovery_records", "context_notes"} {
		var name string
		err := st.SQLDB().QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&name)
		require.NoErrorf(t, err, "table %s should exist", table)
		require.Equal(t, table, name)
	}
	for _, index := range []string{
		"idx_context_notes_session_status",
		"idx_context_notes_status_delivered",
		"idx_recovery_records_session_created",
	} {
		var name string
		err := st.SQLDB().QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?`, index).Scan(&name)
		require.NoErrorf(t, err, "index %s should exist", index)
	}
}

func TestMigrationFileOrderingAndPairs(t *testing.T) {
	for _, dialect := range []string{"sqlite", "postgres"} {
		dir := filepath.Join("..", "store", "migrations", dialect)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		var names []string
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".sql") {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
		require.Contains(t, names, "0001_init.up.sql")
		require.Contains(t, names, "0001_init.down.sql")
		require.Contains(t, names, "0003_autorecover.up.sql")
		require.Contains(t, names, "0003_autorecover.down.sql")

		idx0001, idx0003 := -1, -1
		for i, n := range names {
			if strings.HasPrefix(n, "0001_") && strings.HasSuffix(n, ".up.sql") {
				idx0001 = i
			}
			if strings.HasPrefix(n, "0003_") && strings.HasSuffix(n, ".up.sql") {
				idx0003 = i
			}
		}
		require.Greater(t, idx0003, idx0001, "%s: 0003 must sort after 0001", dialect)

		up, err := os.ReadFile(filepath.Join(dir, "0003_autorecover.up.sql"))
		require.NoError(t, err)
		down, err := os.ReadFile(filepath.Join(dir, "0003_autorecover.down.sql"))
		require.NoError(t, err)
		require.Contains(t, string(up), "CREATE TABLE IF NOT EXISTS recovery_records")
		require.Contains(t, string(up), "CREATE TABLE IF NOT EXISTS context_notes")
		require.Contains(t, string(up), "--bun:split")
		require.Contains(t, string(down), "DROP TABLE IF EXISTS context_notes")
		require.Contains(t, string(down), "DROP TABLE IF EXISTS recovery_records")
	}
}

func TestAutorecoverMigrationDownAndUpRoundTrip(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	down, err := os.ReadFile(filepath.Join("..", "store", "migrations", "sqlite", "0003_autorecover.down.sql"))
	require.NoError(t, err)
	up, err := os.ReadFile(filepath.Join("..", "store", "migrations", "sqlite", "0003_autorecover.up.sql"))
	require.NoError(t, err)
	execSplits := func(sqlText string) {
		for _, stmt := range strings.Split(sqlText, "--bun:split") {
			stmt = strings.TrimSpace(stmt)
			if stmt == "" {
				continue
			}
			_, err := st.SQLDB().ExecContext(ctx, stmt)
			require.NoError(t, err, "statement: %s", stmt)
		}
	}
	execSplits(string(down))
	var count int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('recovery_records','context_notes')`).Scan(&count))
	require.Equal(t, 0, count)
	execSplits(string(up))
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('recovery_records','context_notes')`).Scan(&count))
	require.Equal(t, 2, count)
}

func TestDeriveRecoveryIDValidDeterministicULID(t *testing.T) {
	id1 := DeriveRecoveryID("sess_1", "main", "turn_1", "aaa")
	id2 := DeriveRecoveryID("sess_1", "main", "turn_1", "aaa")
	require.Equal(t, id1, id2)
	require.Len(t, id1, 26)
	parsed, err := ulid.Parse(id1)
	require.NoError(t, err)
	require.Equal(t, id1, parsed.String())

	// Different inputs produce different IDs.
	others := []string{
		DeriveRecoveryID("sess_2", "main", "turn_1", "aaa"),
		DeriveRecoveryID("sess_1", "helper", "turn_1", "aaa"),
		DeriveRecoveryID("sess_1", "main", "turn_2", "aaa"),
		DeriveRecoveryID("sess_1", "main", "turn_1", "bbb"),
	}
	seen := map[string]bool{id1: true}
	for _, o := range others {
		_, err := ulid.Parse(o)
		require.NoError(t, err)
		require.False(t, seen[o], "ID collision for %s", o)
		seen[o] = true
	}
	// Empty agent defaults to main.
	require.Equal(t, id1, DeriveRecoveryID("sess_1", "", "turn_1", "aaa"))
}

func TestSignatureStableAcrossTimestampsAndRandomIDs(t *testing.T) {
	e1 := BridgeError{
		Layer:       "model_provider",
		NumericCode: 503,
		Message:     "upstream timeout request_id=550e8400-e29b-41d4-a716-446655440000 at 2026-12-29T10:11:12.123Z attempt 123456",
	}
	e2 := BridgeError{
		Layer:       "model_provider",
		NumericCode: 503,
		Message:     "Upstream   TIMEOUT request_id=01234567-89ab-cdef-0123-456789abcdef at 2025-01-02 03:04:05.999+08:00 attempt 987654",
	}
	require.Equal(t, e1.Signature(), e2.Signature())

	// ULID and long hex tokens are stripped too.
	e3 := BridgeError{Layer: "gateway", NumericCode: 500, Message: "job 01ARZ3NDEKTSV4RRFFQ69G5FAV failed token deadbeefcafebabe"}
	e4 := BridgeError{Layer: "gateway", NumericCode: 500, Message: "job 01BX5ZZKBKACTAV9WEVGEMMVRZ failed token 0123456789abcdef"}
	require.Equal(t, e3.Signature(), e4.Signature())

	// Words containing digits under 4 chars or plain English words are kept.
	require.Equal(t, "transient error code 42", NormalizeMessage("Transient  error code 42"))
	require.Contains(t, NormalizeMessage("missing input file"), "input")
}

func TestSignatureSensitivity(t *testing.T) {
	base := BridgeError{Layer: "gateway", NumericCode: 503, Message: "service unavailable"}
	require.NotEqual(t, base.Signature(), BridgeError{Layer: "other", NumericCode: 503, Message: "service unavailable"}.Signature())
	require.NotEqual(t, base.Signature(), BridgeError{Layer: "gateway", NumericCode: 502, Message: "service unavailable"}.Signature())
	require.NotEqual(t, base.Signature(), BridgeError{Layer: "gateway", NumericCode: 503, Message: "another error"}.Signature())
}

func TestErrorClassificationTable(t *testing.T) {
	cases := []struct {
		err  BridgeError
		want ErrorCategory
	}{
		{BridgeError{NumericCode: 40110}, CategoryAuthForbidden},
		{BridgeError{NumericCode: 40113}, CategoryProviderModel},
		{BridgeError{NumericCode: 40413}, CategoryProviderModel},
		{BridgeError{NumericCode: 403}, CategoryPermission},
		{BridgeError{NumericCode: 42010}, CategoryPermission},
		{BridgeError{NumericCode: 40001}, CategoryParamInvalid},
		{BridgeError{NumericCode: 42002}, CategoryParamInvalid},
		{BridgeError{NumericCode: 42003}, CategoryParamInvalid},
		{BridgeError{NumericCode: 402}, CategoryQuotaExceeded},
		{BridgeError{NumericCode: 429, Message: "rate limited"}, CategoryRateLimit},
		{BridgeError{NumericCode: 503}, CategoryProviderModel},
		{BridgeError{HTTPStatus: 401}, CategoryAuthForbidden},
		{BridgeError{HTTPStatus: 403}, CategoryPermission},
		{BridgeError{HTTPStatus: 503}, CategoryProviderModel},
		{BridgeError{Message: "context_length_exceeded"}, CategoryContextLength},
		{BridgeError{Message: "maximum context window exceeded"}, CategoryContextLength},
		{BridgeError{Message: "turn interrupted by user"}, CategoryUserHalt},
		{BridgeError{Message: "insufficient_quota"}, CategoryQuotaExceeded},
		{BridgeError{Message: "rate limit exceeded"}, CategoryRateLimit},
		{BridgeError{Message: "connection reset by peer"}, CategoryTransientNetwork},
		{BridgeError{Message: "process restarted"}, CategoryProcessRestart},
		{BridgeError{Message: "attachment file_expired 41003"}, CategoryAttachmentMissing},
	}
	for i, tc := range cases {
		require.Equalf(t, tc.want, ClassifyBridgeError(tc.err), "case %d", i)
	}
}

func TestErrorWhitelistBlockedTable(t *testing.T) {
	cases := []struct {
		err    BridgeError
		reason string
	}{
		{BridgeError{NumericCode: 40110}, "auth_forbidden"},
		{BridgeError{NumericCode: 40111}, "auth_forbidden"},
		{BridgeError{NumericCode: 40112}, "auth_forbidden"},
		{BridgeError{NumericCode: 40113}, "provider_model_not_configured"},
		{BridgeError{NumericCode: 40413}, "provider_model_not_configured"},
		{BridgeError{NumericCode: 403}, "permission"},
		{BridgeError{NumericCode: 42010}, "permission"},
		{BridgeError{NumericCode: 40001}, "param_invalid"},
		{BridgeError{NumericCode: 42002}, "param_invalid"},
		{BridgeError{NumericCode: 42003}, "param_invalid"},
		{BridgeError{HTTPStatus: 403, Category: CategoryTransientNetwork}, "http_auth_forbidden"},
		{BridgeError{Category: CategoryQuotaExceeded}, "quota_exceeded"},
		{BridgeError{Category: CategoryPermission}, "permission"},
		{BridgeError{Category: CategoryParamInvalid}, "param_invalid"},
		{BridgeError{Category: CategoryUserHalt}, "user_halt"},
		{BridgeError{Category: CategoryRateLimit}, "rate_limit"},
		{BridgeError{Category: CategoryInternalGateway}, "internal_gateway"},
		{BridgeError{Category: CategoryProviderModel, NumericCode: 400}, "provider_model_unrecoverable"},
		{BridgeError{Message: "interrupted"}, "user_halt"},
	}
	for i, tc := range cases {
		blocked, reason := CheckErrorWhitelist(tc.err)
		require.Truef(t, blocked, "case %d should be blocked", i)
		require.Equalf(t, tc.reason, reason, "case %d reason", i)
	}
}

func TestErrorWhitelistAllowedCategories(t *testing.T) {
	allowed := []BridgeError{
		{Category: CategoryTransientNetwork, Message: "timeout"},
		{Category: CategoryProviderModel, NumericCode: 503},
		{Category: CategoryProviderModel, NumericCode: 0, Message: "overloaded"},
		{Category: CategoryProcessRestart},
		{Category: CategoryAttachmentMissing},
		{Category: CategoryContextLength},
	}
	for i, e := range allowed {
		blocked, reason := CheckErrorWhitelist(e)
		require.Falsef(t, blocked, "allowed case %d unexpectedly blocked: %s", i, reason)
	}
}

func TestBridgeErrorFromStopFailure(t *testing.T) {
	transient := BridgeErrorFromStopFailure("APIConnectionTimeoutError", "request timed out after 60s")
	require.Equal(t, CategoryTransientNetwork, transient.Category)
	require.True(t, transient.Retryable)
	require.Equal(t, SideEffectNone, transient.SideEffect)
	require.Equal(t, "main", transient.AgentID)

	ctxErr := BridgeErrorFromStopFailure("", "context_length_exceeded: prompt too long")
	require.Equal(t, CategoryContextLength, ctxErr.Category)

	auth := BridgeErrorFromStopFailure("AuthenticationError", "401 unauthorized")
	require.Equal(t, CategoryAuthForbidden, auth.Category)
	require.False(t, auth.Retryable)

	overloaded := BridgeErrorFromStopFailure("OverloadedError", "503 upstream temporarily unavailable")
	require.Equal(t, CategoryTransientNetwork, overloaded.Category)
}

func TestNormalizeErrorKinds(t *testing.T) {
	require.Equal(t, CategoryTransientNetwork, NormalizeError(context.DeadlineExceeded).Category)
	require.Equal(t, CategoryUserHalt, NormalizeError(context.Canceled).Category)
	netErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	require.Equal(t, CategoryTransientNetwork, NormalizeError(netErr).Category)
	require.Equal(t, CategoryContextLength, NormalizeError(errors.New("maximum context window exceeded")).Category)
	require.Equal(t, CategoryInternalGateway, NormalizeError(nil).Category)
}

func TestTruncateRunesUTF8Safe(t *testing.T) {
	s := strings.Repeat("中", 10)
	require.Equal(t, strings.Repeat("中", 5), truncateRunes(s, 5))
	require.Equal(t, 5, runeLen(truncateRunes(s, 5)))
	require.Equal(t, "abc", truncateRunes("abc", 10))
	require.Equal(t, "", truncateRunes("abc", 0))
	mixed := "a中b文c"
	got := truncateRunes(mixed, 3)
	require.Equal(t, "a中b", got)
	require.True(t, strings.HasPrefix(mixed, got))
}

func TestAutoRecoveryFusedErrorEnvelope(t *testing.T) {
	err := &AutoRecoveryFusedError{SessionID: "s1", Consecutive: 2, Max: 2}
	require.True(t, errors.Is(err, ErrAutoRecoveryFused))
	require.Equal(t, 409, err.HTTPStatus())
	require.Equal(t, 42011, err.Code())
	require.Equal(t, "AUTO_RECOVERY_FUSED", err.Details()["reason"])
}

func TestNewBridgeErrorDefaults(t *testing.T) {
	e := NewBridgeError("", 503, "service unavailable")
	require.Equal(t, "gateway", e.Layer)
	require.Equal(t, "main", e.AgentID)
	require.Equal(t, CategoryProviderModel, e.Category)
	require.Equal(t, SideEffectNone, e.SideEffect)
}

func TestTimeToMs(t *testing.T) {
	ts := time.UnixMilli(123456789).UTC()
	require.Equal(t, int64(123456789), timeToMs(ts))
}
