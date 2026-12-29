package attachments

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func uploadAndTransfer(t *testing.T, env *testEnv, h http.Handler, id string, content []byte) string {
	t.Helper()
	uploadOK(t, h, id, content, reqOpts{
		Headers: map[string]string{"X-File-Name": id + ".bin", "X-Mime-Type": "application/octet-stream"},
	})
	require.NoError(t, env.svc.TransferToUpstream(context.Background(), id))
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyUpstream, row.UploadState)
	require.NotNil(t, row.UpstreamFileID)
	return *row.UpstreamFileID
}

func backdateExpiry(t *testing.T, env *testEnv, id string, ms int64) {
	t.Helper()
	_, err := env.st.SQLDB().Exec(`UPDATE gateway_attachments SET expires_at_ms = ? WHERE client_file_id = ?`, ms, id)
	require.NoError(t, err)
}

func TestRefreshPromptFileIDsExpiredReuploadAndAlias(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = time.Hour
	})
	h := testHandler(env.svc)
	ctx := context.Background()
	id := "01REFRESH00000000000000001"
	oldFID := uploadAndTransfer(t, env, h, id, []byte("original attachment bytes"))
	require.Equal(t, 1, fake.callCount())

	backdateExpiry(t, env, id, time.Now().Add(-time.Minute).UnixMilli())
	body := []byte(fmt.Sprintf(`{"prompt_id":"p1","content":[{"type":"text","text":"hi"},{"type":"image","source":{"kind":"file","file_id":%q}},{"type":"file","file_id":%q,"name":"x"}]}`, oldFID, oldFID))
	newBody, changed, err := env.svc.RefreshPromptFileIDs(ctx, body)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, 2, fake.callCount())
	require.NotContains(t, string(newBody), oldFID)
	row, err := env.svc.GetByID(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, row.UpstreamFileID)
	newFID := *row.UpstreamFileID
	require.NotEqual(t, oldFID, newFID)
	require.Contains(t, string(newBody), newFID)
	require.Greater(t, *row.ExpiresAtMs, time.Now().Add(30*time.Minute).UnixMilli())

	// Alias table keeps mapping the old upstream file_id back to the local
	// original so an old body can still trigger a reupload later.
	cid, err := env.svc.lookupClientFileIDByUpstream(ctx, oldFID)
	require.NoError(t, err)
	require.Equal(t, id, cid)
	cid2, err := env.svc.lookupClientFileIDByUpstream(ctx, newFID)
	require.NoError(t, err)
	require.Equal(t, id, cid2)

	// Second refresh using the *old* file_id in a stale body still resolves via
	// the alias table and reuploads a fresh id.
	backdateExpiry(t, env, id, time.Now().Add(-time.Minute).UnixMilli())
	staleBody := []byte(fmt.Sprintf(`{"content":[{"type":"file","file_id":%q}]}`, oldFID))
	newBody2, changed2, err := env.svc.RefreshPromptFileIDs(ctx, staleBody)
	require.NoError(t, err)
	require.True(t, changed2)
	require.Equal(t, 3, fake.callCount())
	row2, err := env.svc.GetByID(ctx, id)
	require.NoError(t, err)
	require.NotEqual(t, oldFID, *row2.UpstreamFileID)
	require.NotEqual(t, newFID, *row2.UpstreamFileID)
	require.Contains(t, string(newBody2), *row2.UpstreamFileID)
	require.NotContains(t, string(newBody2), oldFID)

	var aliasCount int
	require.NoError(t, env.st.SQLDB().QueryRow(
		`SELECT COUNT(*) FROM attachment_file_aliases WHERE client_file_id = ?`, id).Scan(&aliasCount))
	require.Equal(t, 3, aliasCount)
}

func TestRefreshPromptFileIDsNoOpKeepsOriginalBytes(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = time.Hour
	})
	h := testHandler(env.svc)
	id := "01REFRESHNOOP000000000001"
	fid := uploadAndTransfer(t, env, h, id, []byte("abc"))
	body := []byte(fmt.Sprintf(`{"content":[{"type":"file","file_id":%q}]}`, fid))
	out, changed, err := env.svc.RefreshPromptFileIDs(context.Background(), body)
	require.NoError(t, err)
	require.False(t, changed)
	require.True(t, bytes.Equal(body, out))
	require.Equal(t, 1, fake.callCount())
}

func TestRefreshPromptFileIDsUnknownAndEmptyBody(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	body := []byte(`{"content":[{"type":"file","file_id":"f_unknown_direct"}]}`)
	out, changed, err := env.svc.RefreshPromptFileIDs(context.Background(), body)
	require.NoError(t, err)
	require.False(t, changed)
	require.True(t, bytes.Equal(body, out))
	require.Equal(t, 0, fake.callCount())

	out2, changed2, err := env.svc.RefreshPromptFileIDs(context.Background(), nil)
	require.NoError(t, err)
	require.False(t, changed2)
	require.Nil(t, out2)

	_, _, err = env.svc.RefreshPromptFileIDs(context.Background(), []byte("{not json"))
	require.Error(t, err)
}

func TestRefreshPromptFileIDsMultipleAndPreservesNumbers(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = time.Hour
	})
	h := testHandler(env.svc)
	id1 := "01MULTI0000000000000000001"
	id2 := "01MULTI0000000000000000002"
	fid1 := uploadAndTransfer(t, env, h, id1, []byte("one"))
	fid2 := uploadAndTransfer(t, env, h, id2, []byte("two"))
	backdateExpiry(t, env, id1, time.Now().Add(-time.Hour).UnixMilli())
	backdateExpiry(t, env, id2, time.Now().Add(-time.Hour).UnixMilli())

	body := []byte(fmt.Sprintf(`{"content":[{"type":"file","file_id":%q},{"type":"file","file_id":%q},{"type":"file","file_id":%q}],"meta":{"big":123456789012345,"small":1.25}}`, fid1, fid1, fid2))
	out, changed, err := env.svc.RefreshPromptFileIDs(context.Background(), body)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, 4, fake.callCount(), "each distinct file_id reuploaded once")
	require.NotContains(t, string(out), fid1)
	require.NotContains(t, string(out), fid2)
	require.Contains(t, string(out), "123456789012345")
	require.Contains(t, string(out), "1.25")
	row1, _ := env.svc.GetByID(context.Background(), id1)
	row2, _ := env.svc.GetByID(context.Background(), id2)
	require.Contains(t, string(out), *row1.UpstreamFileID)
	require.Contains(t, string(out), *row2.UpstreamFileID)
}

func TestReuploadStaleFilesForceReuploadsEvenWhenNotExpiring(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = time.Hour
	})
	h := testHandler(env.svc)
	id := "01STALEFORCE000000000001"
	oldFID := uploadAndTransfer(t, env, h, id, []byte("stale body"))
	body := []byte(fmt.Sprintf(`{"content":[{"type":"image","source":{"kind":"file","file_id":%q}}]}`, oldFID))
	out, changed, err := env.svc.ReuploadStaleFiles(context.Background(), body)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, 2, fake.callCount())
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Contains(t, string(out), *row.UpstreamFileID)
	require.NotContains(t, string(out), oldFID)
	require.Greater(t, *row.ExpiresAtMs, time.Now().UnixMilli())
}

func TestReuploadStaleFilesUnknownAndErrorPropagation(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	body := []byte(`{"content":[{"type":"file","file_id":"f_nope"}]}`)
	out, changed, err := env.svc.ReuploadStaleFiles(context.Background(), body)
	require.NoError(t, err)
	require.False(t, changed)
	require.True(t, bytes.Equal(body, out))

	h := testHandler(env.svc)
	id := "01STALEERR00000000000001"
	oldFID := uploadAndTransfer(t, env, h, id, []byte("abc"))
	fake.mu.Lock()
	fake.fn = func(ctx context.Context, call int, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error) {
		return "", "", 0, &UpstreamHTTPError{HTTPStatus: 400, Code: 40001, Msg: "rejected", Retryable: false}
	}
	fake.mu.Unlock()
	body2 := []byte(fmt.Sprintf(`{"content":[{"type":"file","file_id":%q}]}`, oldFID))
	_, _, err = env.svc.ReuploadStaleFiles(context.Background(), body2)
	require.Error(t, err)
}

func TestResolveAttachmentReadyUpstreamReadyLocalAndFallback(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	ctx := context.Background()

	idReady := "01RESOLVEREADY0000000001"
	fid := uploadAndTransfer(t, env, h, idReady, []byte("ready"))
	got, ready, err := env.svc.ResolveAttachment(idReady, collab.AttachmentMeta{AttID: idReady})
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, fid, got)

	// attID empty falls back to meta.AttID (same convention).
	got2, ready2, err := env.svc.ResolveAttachment("", collab.AttachmentMeta{AttID: idReady})
	require.NoError(t, err)
	require.True(t, ready2)
	require.Equal(t, fid, got2)

	idLocal := "01RESOLVELOCAL0000000001"
	uploadOK(t, h, idLocal, []byte("pending transfer"), reqOpts{})
	got3, ready3, err := env.svc.ResolveAttachment(idLocal, collab.AttachmentMeta{AttID: idLocal})
	require.NoError(t, err)
	require.False(t, ready3)
	require.Empty(t, got3)

	// Missing row with direct upstream file id metadata falls back to it.
	got4, ready4, err := env.svc.ResolveAttachment("01MISSINGROW000000000001", collab.AttachmentMeta{UpstreamFileID: "f_direct"})
	require.NoError(t, err)
	require.True(t, ready4)
	require.Equal(t, "f_direct", got4)

	got5, ready5, err := env.svc.ResolveAttachment("bad.id", collab.AttachmentMeta{})
	require.NoError(t, err)
	require.False(t, ready5)
	require.Empty(t, got5)

	// Compile-time interface values are usable through the interfaces.
	var resolver collab.AttachmentResolver = env.svc
	_, _, err = resolver.ResolveAttachment(idReady, collab.AttachmentMeta{AttID: idReady})
	require.NoError(t, err)
	var refresher delivery.AttachmentRefresher = env.svc
	_, _, err = refresher.RefreshPromptFileIDs(ctx, []byte(`{"content":[]}`))
	require.NoError(t, err)
	var reuploader delivery.AttachmentReuploader = env.svc
	_, _, err = reuploader.ReuploadStaleFiles(ctx, []byte(`{"content":[]}`))
	require.NoError(t, err)
}

func TestResolveAttachmentExpiredEnqueuesRetransferWhenRiverConfigured(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	_ = newUnstartedRiverClient(t, env, env.svc)
	h := testHandler(env.svc)
	id := "01RESOLVEEXPIRED000000001"
	uploadAndTransfer(t, env, h, id, []byte("expiring"))
	backdateExpiry(t, env, id, time.Now().Add(-time.Minute).UnixMilli())

	got, ready, err := env.svc.ResolveAttachment(id, collab.AttachmentMeta{AttID: id})
	require.NoError(t, err)
	require.False(t, ready)
	require.Empty(t, got)
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.EqualValues(t, 2, row.UploadEpoch)
	require.Equal(t, StateReadyLocal, row.UploadState)
	require.Equal(t, 1, fake.callCount(), "resolver enqueues instead of uploading synchronously")

	rows, err := env.st.SQLDB().Query(`SELECT json(args) FROM river_job WHERE kind = 'attachment_upload' ORDER BY id ASC`)
	require.NoError(t, err)
	defer rows.Close()
	var argsList []string
	for rows.Next() {
		var raw string
		require.NoError(t, rows.Scan(&raw))
		argsList = append(argsList, raw)
	}
	require.NoError(t, rows.Err())
	require.Len(t, argsList, 2)
	var last struct {
		UploadEpoch int64  `json:"upload_epoch"`
		Reason      string `json:"reason"`
	}
	require.NoError(t, json.Unmarshal([]byte(argsList[1]), &last))
	require.EqualValues(t, 2, last.UploadEpoch)
	require.Equal(t, "expired", last.Reason)
}

func TestResolveAttachmentExpiredSyncReuploadWithoutRiver(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01RESOLVESYNC00000000001"
	oldFID := uploadAndTransfer(t, env, h, id, []byte("sync fallback"))
	backdateExpiry(t, env, id, time.Now().Add(-time.Minute).UnixMilli())

	got, ready, err := env.svc.ResolveAttachment(id, collab.AttachmentMeta{AttID: id})
	require.NoError(t, err)
	require.True(t, ready)
	require.NotEmpty(t, got)
	require.NotEqual(t, oldFID, got)
	require.Equal(t, 2, fake.callCount())
}

func TestEnqueueRetransferBumpsEpochAndRejectsReceiving(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	_ = newUnstartedRiverClient(t, env, env.svc)
	h := testHandler(env.svc)
	id := "01ENQUEUERETX00000000001"
	uploadOK(t, h, id, []byte("abc"), reqOpts{})
	epoch, err := env.svc.EnqueueRetransfer(context.Background(), id, "manual")
	require.NoError(t, err)
	require.EqualValues(t, 2, epoch)
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.EqualValues(t, 2, row.UploadEpoch)
	require.Equal(t, StateReadyLocal, row.UploadState)

	partialID := "01ENQUEUERECEIVING000001"
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+partialID, reqOpts{
		Body:    []byte("1234"),
		Headers: map[string]string{"Upload-Offset": "0", "Upload-Length": "10"},
	})
	require.Equal(t, http.StatusOK, rec.Code)
	_, err = env.svc.EnqueueRetransfer(context.Background(), partialID, "manual")
	require.Error(t, err)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
}

func TestMigration0004IdempotentAndSchemaObjects(t *testing.T) {
	env := newTestEnv(t, nil)
	ctx := context.Background()
	// Second RunMigrations must be a no-op.
	require.NoError(t, store.RunMigrations(ctx, env.st))

	for _, name := range []string{"gateway_attachments", "attachment_file_aliases"} {
		var n int
		require.NoError(t, env.st.SQLDB().QueryRow(
			`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, name).Scan(&n))
		require.Equal(t, 1, n, "table %s missing", name)
	}
	for _, idx := range []string{
		"idx_attachments_user_state",
		"idx_attachments_expires_at",
		"idx_attachments_state_updated",
		"idx_attachment_file_aliases_client",
	} {
		var n int
		require.NoError(t, env.st.SQLDB().QueryRow(
			`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?`, idx).Scan(&n))
		require.Equal(t, 1, n, "index %s missing", idx)
	}
	// Postgres pair exists and uses BIGINT timestamps.
	pgUp, err := os.ReadFile("../store/migrations/postgres/0004_attachments.up.sql")
	require.NoError(t, err)
	require.Contains(t, string(pgUp), "gateway_attachments")
	require.Contains(t, string(pgUp), "BIGINT")
	require.Contains(t, string(pgUp), "attachment_file_aliases")
	pgDown, err := os.ReadFile("../store/migrations/postgres/0004_attachments.down.sql")
	require.NoError(t, err)
	require.Contains(t, string(pgDown), "DROP TABLE IF EXISTS gateway_attachments")
	require.Contains(t, string(pgDown), "DROP TABLE IF EXISTS attachment_file_aliases")
}

func TestMigration0004DownDropsTablesCleanly(t *testing.T) {
	env := newTestEnv(t, nil)
	raw, err := os.ReadFile("../store/migrations/sqlite/0004_attachments.down.sql")
	require.NoError(t, err)
	for _, stmt := range strings.Split(string(raw), "--bun:split") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		_, err = env.st.SQLDB().ExecContext(context.Background(), stmt)
		require.NoError(t, err)
	}
	for _, name := range []string{"gateway_attachments", "attachment_file_aliases"} {
		var n int
		require.NoError(t, env.st.SQLDB().QueryRow(
			`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, name).Scan(&n))
		require.Equal(t, 0, n, "table %s should be dropped", name)
	}
}

func TestHandlerGetMissingAndFailedErrorFields(t *testing.T) {
	fake := &fakeUpstream{}
	fake.fn = func(ctx context.Context, call int, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error) {
		return "", "", 0, &UpstreamHTTPError{HTTPStatus: 400, Code: 40001, Msg: "rejected by upstream", Retryable: false}
	}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01FAILEDSTATUS0000000001"
	uploadOK(t, h, id, []byte("abc"), reqOpts{})
	require.Error(t, env.svc.TransferToUpstream(context.Background(), id))
	rec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id, reqOpts{})
	require.Equal(t, http.StatusOK, rec.Code)
	data := parseAttachmentData(t, rec)
	require.Equal(t, "failed", data.UploadState)
	require.NotNil(t, data.Error)
	require.Equal(t, 40001, data.Error.Code)
	require.Contains(t, data.Error.Message, "rejected by upstream")
	require.False(t, data.Error.Retryable)

	missing := doRequest(t, h, http.MethodGet, "/api/v1/attachments/01DOESNOTEXIST000000001", reqOpts{})
	require.Equal(t, http.StatusNotFound, missing.Code)
	require.Equal(t, 40404, parseEnvelope(t, missing).Code)
}

func TestRawReturns404WhenOriginalMissingAndServesCommittedPrefixOnly(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)

	id := "01RAWPREFIX000000000000001"
	content := randomBytes(100)
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[:40],
		Headers: map[string]string{"Upload-Offset": "0", "Upload-Length": "100"},
	})
	require.Equal(t, http.StatusOK, rec.Code)
	// Append uncommitted garbage bytes directly to the blob; raw must serve
	// only the committed 40-byte prefix.
	f, err := os.OpenFile(env.dir+"/attachments/"+id+"/blob.bin", os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = f.Write([]byte("UNCOMMITTED-TAIL-BYTES"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	raw := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{})
	require.Equal(t, http.StatusOK, raw.Code)
	require.Equal(t, content[:40], raw.Body.Bytes())

	require.NoError(t, os.Remove(env.dir+"/attachments/"+id+"/blob.bin"))
	raw2 := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{})
	require.Equal(t, http.StatusNotFound, raw2.Code)
	require.Equal(t, 40404, parseEnvelope(t, raw2).Code)
}

func TestUploadStatusOnlyServesLatestUncommittedTailScenario(t *testing.T) {
	// Regression guard: if a blob has extra bytes beyond the DB offset due to a
	// crash, a resumed PUT truncates to DB offset before appending.
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01CRASHTAIL00000000000001"
	content := randomBytes(100)
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[:40],
		Headers: map[string]string{"Upload-Offset": "0", "Upload-Length": "100"},
	})
	require.Equal(t, http.StatusOK, rec.Code)
	blob := env.dir + "/attachments/" + id + "/blob.bin"
	f, err := os.OpenFile(blob, os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = f.Write(randomBytes(30))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	resumed := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[40:],
		Headers: map[string]string{"Upload-Offset": "40"},
	})
	require.Equal(t, http.StatusOK, resumed.Code, resumed.Body.String())
	data := parseAttachmentData(t, resumed)
	require.Equal(t, "stored", data.UploadState)
	disk, err := os.ReadFile(blob)
	require.NoError(t, err)
	require.Equal(t, content, disk)
	require.Equal(t, shaHex(content), *data.Sha256)
}

func TestUploadErrorsDoNotLeakPartialState(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01PARTIALERR000000000001"
	content := randomBytes(50)
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[:20],
		Headers: map[string]string{"Upload-Offset": "0", "Upload-Length": "50"},
	})
	require.Equal(t, http.StatusOK, rec.Code)
	// Expected-size violation: body claims to be only expected 50 but sends more?
	// Send offset 20 with 40 bytes and Upload-Length still 50 -> current 60 > 50.
	over := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    randomBytes(40),
		Headers: map[string]string{"Upload-Offset": "20"},
	})
	require.Equal(t, http.StatusBadRequest, over.Code, over.Body.String())
	require.Equal(t, CodeValidationFailed, parseEnvelope(t, over).Code)
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.EqualValues(t, 20, row.Size)
	disk, err := os.ReadFile(env.dir + "/attachments/" + id + "/blob.bin")
	require.NoError(t, err)
	require.Equal(t, content[:20], disk)
}
