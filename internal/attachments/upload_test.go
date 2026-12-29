package attachments

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/stretchr/testify/require"
)

func shaHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestValidateClientFileIDRejectsTraversalAndInvalid(t *testing.T) {
	invalid := []string{
		"", "..", ".", "../evil", "a/b", "a\\b", "..\\evil",
		strings.Repeat("a", 65), strings.Repeat("a", 100),
		"abc def", "abc.def", "id?", "id\n", "中文", "id%00", "/abs", "a:b",
	}
	for _, id := range invalid {
		err := ValidateClientFileID(id)
		require.ErrorIs(t, err, ErrInvalidClientID, "id=%q should be rejected", id)
	}
	valid := []string{"a", "01JABCDEF1234567890", "abc_def-09", strings.Repeat("a", 64)}
	for _, id := range valid {
		require.NoError(t, ValidateClientFileID(id), "id=%q should be valid", id)
	}
}

func TestUploadOriginalPathIsRelativeAndSurvivesDataDirMove(t *testing.T) {
	parent := t.TempDir()
	data1 := filepath.Join(parent, "mount-a")
	data2 := filepath.Join(parent, "mount-b")
	require.NoError(t, os.MkdirAll(data1, 0o700))
	ctx := context.Background()
	st1, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: data1})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st1))
	svc1, err := NewService(st1, Config{DataDir: data1})
	require.NoError(t, err)

	content := randomBytes(4096)
	id := "01MOVEULID000000000000001"
	h1 := testHandler(svc1)
	data := uploadOK(t, h1, id, content, reqOpts{
		Headers: map[string]string{"X-File-Name": "doc.bin", "X-Mime-Type": "application/octet-stream"},
	})
	require.Equal(t, "stored", data.UploadState)

	row, err := svc1.GetByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, filepath.ToSlash(filepath.Join("attachments", id, "blob.bin")), row.OriginalPath)
	require.False(t, filepath.IsAbs(row.OriginalPath))
	require.NotContains(t, row.OriginalPath, data1)
	require.NotContains(t, row.OriginalPath, "mount-a")

	svc1.Close()
	require.NoError(t, st1.Close())
	require.NoError(t, os.Rename(data1, data2))

	st2, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: data2})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st2))
	svc2, err := NewService(st2, Config{DataDir: data2})
	require.NoError(t, err)
	t.Cleanup(func() {
		svc2.Close()
		require.NoError(t, st2.Close())
	})
	row2, err := svc2.GetByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, row.OriginalPath, row2.OriginalPath)
	rec := doRequest(t, testHandler(svc2), http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{})
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, content, rec.Body.Bytes())
}

func TestUploadWholeFileRoundTripResponseSchemaAndDisk(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01ROUNDTRIP000000000000001"
	content := randomBytes(12345)
	data := uploadOK(t, h, id, content, reqOpts{
		Headers: map[string]string{
			"X-File-Name": "report.bin",
			"X-Mime-Type": "application/octet-stream",
		},
	})
	require.Equal(t, id, data.ClientFileID)
	require.NotNil(t, data.Size)
	require.EqualValues(t, len(content), *data.Size)
	require.NotNil(t, data.BytesReceived)
	require.EqualValues(t, len(content), *data.BytesReceived)
	require.EqualValues(t, len(content), data.UploadOffset)
	require.NotNil(t, data.Sha256)
	require.Equal(t, shaHex(content), *data.Sha256)
	require.Equal(t, "stored", data.UploadState)
	require.NotNil(t, data.Name)
	require.Equal(t, "report.bin", *data.Name)
	require.NotNil(t, data.MediaType)
	require.Equal(t, "application/octet-stream", *data.MediaType)
	require.NotNil(t, data.Kind)
	require.Equal(t, "file", *data.Kind)
	require.NotNil(t, data.UploadProgress)
	require.Equal(t, 1.0, *data.UploadProgress)

	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyLocal, row.UploadState)
	require.NotNil(t, row.SHA256)
	require.Equal(t, shaHex(content), *row.SHA256)
	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, content, disk)

	// Envelope fields per protocol/openapi.yaml Envelope.
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id+"2", reqOpts{
		Body: content,
	})
	require.Equal(t, http.StatusOK, rec.Code)
	envl := parseEnvelope(t, rec)
	require.Equal(t, 0, envl.Code)
	require.Equal(t, "ok", envl.Msg)
	require.NotEmpty(t, envl.RequestID)

	getRec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id, reqOpts{})
	require.Equal(t, http.StatusOK, getRec.Code)
	got := parseAttachmentData(t, getRec)
	require.Equal(t, data.UploadState, got.UploadState)
	require.Equal(t, data.UploadOffset, got.UploadOffset)
	require.Equal(t, *data.Sha256, *got.Sha256)
}

func TestUploadSniffsMimeAndDefaultsName(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)

	img := jpegBytes(t, 16, 12)
	id1 := "01SNIFFJPEG00000000000001"
	data := uploadOK(t, h, id1, img, reqOpts{})
	require.NotNil(t, data.MediaType)
	require.True(t, strings.HasPrefix(*data.MediaType, "image/jpeg"), *data.MediaType)
	require.NotNil(t, data.Kind)
	require.Equal(t, KindImage, *data.Kind)
	require.NotNil(t, data.Name)
	require.Equal(t, "upload_"+id1, *data.Name)

	text := []byte("this is a plain text attachment body for mime sniffing")
	id2 := "01SNIFFTEXT00000000000002"
	data2 := uploadOK(t, h, id2, text, reqOpts{})
	require.True(t, strings.HasPrefix(*data2.MediaType, "text/plain"), *data2.MediaType)
	require.Equal(t, KindFile, *data2.Kind)
}

func TestResumeUploadWithOffsetAppendsAndShaMatches(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01RESUME000000000000000001"
	content := randomBytes(100)
	exp := int64(100)

	first := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body: content[:40],
		Headers: map[string]string{
			"Upload-Offset": "0",
			"Upload-Length": "100",
		},
	})
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	d1 := parseAttachmentData(t, first)
	require.Equal(t, "uploading", d1.UploadState)
	require.EqualValues(t, 40, d1.UploadOffset)
	require.EqualValues(t, 40, *d1.BytesReceived)
	require.EqualValues(t, 100, *d1.Size)
	require.Nil(t, d1.Sha256)
	require.InDelta(t, 0.4, *d1.UploadProgress, 1e-9)

	second := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[40:],
		Headers: map[string]string{"Upload-Offset": "40"},
	})
	require.Equal(t, http.StatusOK, second.Code, second.Body.String())
	d2 := parseAttachmentData(t, second)
	require.Equal(t, "stored", d2.UploadState)
	require.EqualValues(t, 100, d2.UploadOffset)
	require.EqualValues(t, 100, *d2.Size)
	require.NotNil(t, d2.Sha256)
	require.Equal(t, shaHex(content), *d2.Sha256)
	require.NotNil(t, d2.UploadProgress)
	require.Equal(t, 1.0, *d2.UploadProgress)

	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, content, disk)
	_ = exp
}

func TestOffsetMismatchReturns409RealOffsetAndPreservesData(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01OFFSET000000000000000001"
	content := randomBytes(100)

	first := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[:40],
		Headers: map[string]string{"Upload-Offset": "0", "Upload-Length": "100"},
	})
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())

	for _, off := range []string{"35", "45"} {
		rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
			Body:    []byte("xxxxx"),
			Headers: map[string]string{"Upload-Offset": off},
		})
		require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		envl := parseEnvelope(t, rec)
		require.Equal(t, CodeUploadOffsetMismatch, envl.Code)
		require.Equal(t, "UPLOAD_OFFSET_MISMATCH", envl.Details["reason"])
		var payload struct {
			ClientFileID string `json:"client_file_id"`
			UploadOffset int64  `json:"upload_offset"`
		}
		require.NoError(t, jsonUnmarshal(envl.Data, &payload))
		require.Equal(t, id, payload.ClientFileID)
		require.EqualValues(t, 40, payload.UploadOffset)

		row, err := env.svc.GetByID(context.Background(), id)
		require.NoError(t, err)
		require.EqualValues(t, 40, row.Size)
		require.Equal(t, StateReceiving, row.UploadState)
		disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
		require.NoError(t, err)
		require.Equal(t, content[:40], disk)
	}

	ok := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content[40:],
		Headers: map[string]string{"Upload-Offset": "40"},
	})
	require.Equal(t, http.StatusOK, ok.Code, ok.Body.String())
	d := parseAttachmentData(t, ok)
	require.Equal(t, "stored", d.UploadState)
	require.Equal(t, shaHex(content), *d.Sha256)
	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, content, disk)
}

func TestUploadOffsetSkippedOnNewFileRejectedWithOffsetZero(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01SKIPNEW00000000000000001"
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    []byte("12345"),
		Headers: map[string]string{"Upload-Offset": "45"},
	})
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	envl := parseEnvelope(t, rec)
	require.Equal(t, CodeUploadOffsetMismatch, envl.Code)
	var payload struct {
		UploadOffset int64 `json:"upload_offset"`
	}
	require.NoError(t, jsonUnmarshal(envl.Data, &payload))
	require.EqualValues(t, 0, payload.UploadOffset)
	_, err := env.svc.GetByID(context.Background(), id)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestRepeatCompleteUploadWithoutOffsetIsIdempotent(t *testing.T) {
	env := newTestEnv(t, nil)
	_ = newUnstartedRiverClient(t, env, env.svc)
	h := testHandler(env.svc)
	id := "01IDEMPOTENT00000000000001"
	content := randomBytes(2048)
	_ = uploadOK(t, h, id, content, reqOpts{Headers: map[string]string{"X-File-Name": "a.bin"}})

	countJobs := func() int {
		var n int
		require.NoError(t, env.st.SQLDB().QueryRow(
			`SELECT COUNT(*) FROM river_job WHERE kind = 'attachment_upload'`).Scan(&n))
		return n
	}
	require.Equal(t, 1, countJobs())

	// Repeat full PUT without Upload-Offset and with identical content.
	again := uploadOK(t, h, id, content, reqOpts{Headers: map[string]string{"X-File-Name": "a.bin"}})
	require.Equal(t, "stored", again.UploadState)
	require.Equal(t, shaHex(content), *again.Sha256)
	require.Equal(t, 1, countJobs(), "idempotent repeat must not enqueue another transfer")

	// Repeat with Upload-Offset: 0 and identical content (concurrent retry).
	again0 := uploadOK(t, h, id, content, reqOpts{Headers: map[string]string{"Upload-Offset": "0"}})
	require.Equal(t, "stored", again0.UploadState)
	require.Equal(t, 1, countJobs())

	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, content, disk)
}

func TestRepeatCompleteUploadMismatchedContentConflict(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01MISMATCH0000000000000001"
	content := randomBytes(512)
	uploadOK(t, h, id, content, reqOpts{})

	other := append([]byte(nil), content...)
	other[0] ^= 0xFF
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{Body: other})
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	envl := parseEnvelope(t, rec)
	require.Equal(t, CodeUploadOffsetMismatch, envl.Code)

	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, content, disk)
}

func TestResetPartialUploadWithoutOffsetOverwritesFromZero(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01RESETPARTIAL000000000001"
	first := randomBytes(100)
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    first[:40],
		Headers: map[string]string{"Upload-Offset": "0", "Upload-Length": "100"},
	})
	require.Equal(t, http.StatusOK, rec.Code)

	second := randomBytes(50)
	data := uploadOK(t, h, id, second, reqOpts{})
	require.Equal(t, "stored", data.UploadState)
	require.EqualValues(t, 50, data.UploadOffset)
	require.EqualValues(t, 50, *data.Size)
	require.Equal(t, shaHex(second), *data.Sha256)
	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, second, disk)
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyLocal, row.UploadState)
	require.Nil(t, row.ExpectedSize)
}

func TestConcurrentSameClientFileIDUploadsAreSerializedAndIdempotent(t *testing.T) {
	env := newTestEnv(t, nil)
	id := "01CONCURRENT00000000000001"
	content := randomBytes(4096)
	offset := int64(0)
	const workers = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			off := offset
			_, err := env.svc.Upload(context.Background(), UploadRequest{
				ClientFileID:  id,
				Principal:     userA,
				FileName:      "same.bin",
				MimeType:      "application/octet-stream",
				ContentLength: int64(len(content)),
				UploadOffset:  &off,
				Body:          bytes.NewReader(content),
			})
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	disk, err := os.ReadFile(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.Equal(t, content, disk)
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyLocal, row.UploadState)
	require.EqualValues(t, len(content), row.Size)
	require.NotNil(t, row.SHA256)
	require.Equal(t, shaHex(content), *row.SHA256)
}

type gatedReader struct {
	data    []byte
	pos     int
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedReader) Read(p []byte) (int, error) {
	g.once.Do(func() { close(g.started) })
	if g.pos == 0 {
		n := copy(p, g.data[:min(1024, len(g.data))])
		g.pos += n
		return n, nil
	}
	<-g.release
	if g.pos >= len(g.data) {
		return 0, io.EOF
	}
	n := copy(p, g.data[g.pos:])
	g.pos += n
	return n, nil
}

func TestDifferentClientFileIDsUploadInParallel(t *testing.T) {
	env := newTestEnv(t, nil)
	slow := &gatedReader{
		data:    randomBytes(4096),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	done1 := make(chan error, 1)
	go func() {
		_, err := env.svc.Upload(context.Background(), UploadRequest{
			ClientFileID:  "01PARALLELA000000000000001",
			Principal:     userA,
			ContentLength: -1,
			Body:          slow,
		})
		done1 <- err
	}()
	select {
	case <-slow.started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow upload did not start")
	}

	done2 := make(chan error, 1)
	go func() {
		_, err := env.svc.Upload(context.Background(), UploadRequest{
			ClientFileID: "01PARALLELB000000000000001",
			Principal:    userA,
			Body:         bytes.NewReader(randomBytes(256)),
		})
		done2 <- err
	}()
	select {
	case err := <-done2:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("different client_file_id upload was blocked by slow upload")
	}
	close(slow.release)
	require.NoError(t, <-done1)
}

type countingReader struct {
	r     io.Reader
	count atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.count.Add(int64(n))
	return n, err
}

func TestUploadTooLargeStreamingAbortsWith413Code42008(t *testing.T) {
	env := newTestEnv(t, func(c *Config) {
		c.MaxUploadBytes = 100 * 1024
	})
	h := testHandler(env.svc)
	id := "01TOOLARGE0000000000000001"
	body := randomBytes(300 * 1024)
	cr := &countingReader{r: bytes.NewReader(body)}
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Reader:  cr,
		Chunked: true,
	})
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	envl := parseEnvelope(t, rec)
	require.Equal(t, 42008, envl.Code)
	require.Equal(t, "UPLOAD_TOO_LARGE", envl.Details["reason"])
	require.Less(t, cr.count.Load(), int64(len(body)), "handler must stop reading once limit exceeded")

	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.EqualValues(t, 0, row.Size)
	require.LessOrEqual(t, row.Size, int64(100*1024))
	info, err := os.Stat(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	if err == nil {
		require.LessOrEqual(t, info.Size(), int64(100*1024))
	}
}

func TestUploadPredeclaredTooLargeRejectedBeforeWriting(t *testing.T) {
	env := newTestEnv(t, func(c *Config) {
		c.MaxUploadBytes = 100 * 1024
	})
	h := testHandler(env.svc)

	// Upload-Length declares > limit.
	id1 := "01PRETOOBIGA00000000000001"
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id1, reqOpts{
		Body:    []byte("small"),
		Headers: map[string]string{"Upload-Length": "200000"},
	})
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	require.Equal(t, 42008, parseEnvelope(t, rec).Code)
	_, err := env.svc.GetByID(context.Background(), id1)
	require.ErrorIs(t, err, ErrNotFound)

	// Request Content-Length > limit.
	id2 := "01PRETOOBIGB00000000000002"
	big := randomBytes(200 * 1024)
	rec2 := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id2, reqOpts{
		Body: big,
	})
	require.Equal(t, http.StatusRequestEntityTooLarge, rec2.Code)
	require.Equal(t, 42008, parseEnvelope(t, rec2).Code)
	_, err = env.svc.GetByID(context.Background(), id2)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestUploadSHA256HeaderMismatchResetsAndAllowsRetry(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01SHAERROR0000000000000001"
	content := randomBytes(1024)
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Body:    content,
		Headers: map[string]string{"X-Content-SHA256": strings.Repeat("0", 64)},
	})
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	envl := parseEnvelope(t, rec)
	require.Equal(t, CodeValidationFailed, envl.Code)
	require.Equal(t, "CHECKSUM_MISMATCH", envl.Details["reason"])

	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReceiving, row.UploadState)
	require.EqualValues(t, 0, row.Size)
	require.Nil(t, row.SHA256)
	info, err := os.Stat(filepath.Join(env.dir, "attachments", id, "blob.bin"))
	require.NoError(t, err)
	require.EqualValues(t, 0, info.Size())

	ok := uploadOK(t, h, id, content, reqOpts{
		Headers: map[string]string{"X-Content-SHA256": shaHex(content)},
	})
	require.Equal(t, "stored", ok.UploadState)
	require.Equal(t, shaHex(content), *ok.Sha256)
}

func TestUploadQueryAndHeaderMetadata(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	img := jpegBytes(t, 20, 20)

	id1 := "01METAQUERY000000000000001"
	d1 := uploadOK(t, h, id1, img, reqOpts{
		Query: "name=photo.jpg&mime_type=image%2Fjpeg&custom_name=My%20Photo&session_id=sess-1&scope_key=s%3A123",
	})
	require.Equal(t, "My Photo", *d1.Name)
	require.Equal(t, "image/jpeg", *d1.MediaType)
	require.Equal(t, KindImage, *d1.Kind)
	row1, err := env.svc.GetByID(context.Background(), id1)
	require.NoError(t, err)
	require.Equal(t, "photo.jpg", row1.FileName)
	require.Equal(t, "My Photo", *row1.CustomName)
	require.Equal(t, "sess-1", *row1.SessionID)
	require.Equal(t, "s:123", *row1.ScopeKey)

	id2 := "01METAHEADER00000000000002"
	d2 := uploadOK(t, h, id2, img, reqOpts{
		Headers: map[string]string{
			"X-File-Name":   "hdr.png",
			"X-Mime-Type":   "image/png",
			"X-Custom-Name": "Header Name",
			"X-Session-ID":  "sess-h",
			"X-Scope-Key":   "scope-h",
		},
	})
	require.Equal(t, "Header Name", *d2.Name)
	require.Equal(t, "image/png", *d2.MediaType)
	row2, err := env.svc.GetByID(context.Background(), id2)
	require.NoError(t, err)
	require.Equal(t, "hdr.png", row2.FileName)
	require.Equal(t, "sess-h", *row2.SessionID)
	require.Equal(t, "scope-h", *row2.ScopeKey)
}

func TestAccessControlDefaultUploaderAndAdmin(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01ACCESS000000000000000001"
	img := jpegBytes(t, 32, 24)
	d := uploadOK(t, h, id, img, reqOpts{
		Principal: "user-a",
		Headers:   map[string]string{"X-File-Name": "a.jpg", "X-Mime-Type": "image/jpeg"},
	})
	require.Equal(t, "stored", d.UploadState)

	// Non-owner member cannot read status, thumb, raw, and cannot overwrite.
	for _, path := range []string{
		"/api/v1/attachments/" + id,
		"/api/v1/attachments/" + id + "/thumb",
		"/api/v1/attachments/" + id + "/raw",
	} {
		rec := doRequest(t, h, http.MethodGet, path, reqOpts{Principal: "user-b"})
		require.Equal(t, http.StatusForbidden, rec.Code, "path=%s body=%s", path, rec.Body.String())
		require.Equal(t, 42010, parseEnvelope(t, rec).Code)
	}
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, reqOpts{
		Principal: "user-b",
		Body:      img,
	})
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, 42010, parseEnvelope(t, rec).Code)

	// Admin can read everything, including lazy thumbnail.
	adm := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id, reqOpts{Principal: "admin"})
	require.Equal(t, http.StatusOK, adm.Code)
	raw := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{Principal: "ops-admin"})
	require.Equal(t, http.StatusOK, raw.Code)
	require.Equal(t, img, raw.Body.Bytes())
	thumb := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{Principal: "admin"})
	require.Equal(t, http.StatusOK, thumb.Code)
	require.Equal(t, "image/jpeg", headerValue(thumb, "Content-Type"))
	require.NotEmpty(t, headerValue(thumb, "ETag"))

	// Unauthenticated request rejected.
	unauth := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id, reqOpts{Principal: "none"})
	require.Equal(t, http.StatusUnauthorized, unauth.Code)
	require.Equal(t, CodeUnauthorized, parseEnvelope(t, unauth).Code)
}

func TestSessionAccessCheckerAllowsSessionMembers(t *testing.T) {
	env := newTestEnv(t, func(c *Config) {
		c.SessionAccessChecker = func(ctx context.Context, p tenancy.Principal, sessionID string) bool {
			return p.UserID == userB.UserID && sessionID == "sess-shared"
		}
	})
	h := testHandler(env.svc)
	img := jpegBytes(t, 16, 16)

	sharedID := "01SHARED000000000000000001"
	uploadOK(t, h, sharedID, img, reqOpts{
		Principal: "user-a",
		Headers: map[string]string{
			"X-Session-ID": "sess-shared",
			"X-Mime-Type":  "image/jpeg",
		},
	})
	for _, path := range []string{
		"/api/v1/attachments/" + sharedID,
		"/api/v1/attachments/" + sharedID + "/raw",
		"/api/v1/attachments/" + sharedID + "/thumb",
	} {
		rec := doRequest(t, h, http.MethodGet, path, reqOpts{Principal: "user-b"})
		require.Equal(t, http.StatusOK, rec.Code, "path=%s body=%s", path, rec.Body.String())
	}

	privateID := "01PRIVATE00000000000000002"
	uploadOK(t, h, privateID, img, reqOpts{
		Principal: "user-a",
		Headers:   map[string]string{"X-Session-ID": "sess-private"},
	})
	rec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+privateID, reqOpts{Principal: "user-b"})
	require.Equal(t, http.StatusForbidden, rec.Code)
}

func TestCanAccessDirectSemantics(t *testing.T) {
	checked := false
	env := newTestEnv(t, func(c *Config) {
		c.SessionAccessChecker = func(ctx context.Context, p tenancy.Principal, sessionID string) bool {
			checked = true
			return p.UserID == userB.UserID
		}
	})
	h := testHandler(env.svc)
	id := "01CANACCESS000000000000001"
	uploadOK(t, h, id, []byte("hello"), reqOpts{
		Principal: "user-a",
		Headers:   map[string]string{"X-Session-ID": "sess-x"},
	})
	ctx := context.Background()
	ok, err := env.svc.CanAccess(ctx, userA, id)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = env.svc.CanAccess(ctx, admin, id)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = env.svc.CanAccess(ctx, userB, id)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, checked)
	_, err = env.svc.CanAccess(ctx, userB, "01MISSING0000000000000001")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestUploadInvalidClientFileIDViaHandlerAndService(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/bad.id", reqOpts{Body: []byte("x")})
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	envl := parseEnvelope(t, rec)
	require.Equal(t, CodeValidationFailed, envl.Code)
	require.Equal(t, "INVALID_CLIENT_FILE_ID", envl.Details["reason"])

	_, err := env.svc.Upload(context.Background(), UploadRequest{
		ClientFileID: "../evil",
		Principal:    userA,
		Body:         bytes.NewReader([]byte("x")),
	})
	require.ErrorIs(t, err, ErrInvalidClientID)
}

func jsonUnmarshal(raw []byte, v any) error {
	return json.Unmarshal(raw, v)
}
