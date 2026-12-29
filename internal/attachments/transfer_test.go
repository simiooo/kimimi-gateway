package attachments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/disintegration/imaging"
	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestRiverEndToEndUploadTransferThumbnailAnd304(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = 2 * time.Hour
		c.TransferTimeout = 5 * time.Second
	})
	_ = startRiver(t, env, env.svc)
	h := testHandler(env.svc)

	id := "01RIVERE2E0000000000000001"
	img := jpegBytes(t, 1024, 768)
	up := uploadOK(t, h, id, img, reqOpts{
		Query: "name=big.jpg&mime_type=image%2Fjpeg&custom_name=Nice%20Picture",
	})
	require.Equal(t, "stored", up.UploadState)

	ctx := context.Background()
	var row *Attachment
	waitFor(t, 5*time.Second, "attachment ready_upstream", func() bool {
		r, err := env.svc.GetByID(ctx, id)
		if err != nil || r.UploadState != StateReadyUpstream {
			return false
		}
		row = r
		return true
	})
	require.NotNil(t, row.UpstreamFileID)
	require.True(t, strings.HasPrefix(*row.UpstreamFileID, "f_fake"))
	require.NotNil(t, row.ExpiresAtMs)
	require.Greater(t, *row.ExpiresAtMs, time.Now().Add(time.Hour).UnixMilli())
	require.NotNil(t, row.UpstreamURL)
	require.NotNil(t, row.ThumbPath)
	require.Equal(t, filepath.ToSlash(filepath.Join("attachments", id, "thumb.jpg")), *row.ThumbPath)

	require.Equal(t, 1, fake.callCount())
	last := fake.lastUpload()
	require.Equal(t, "big.jpg", last.FileName)
	require.Equal(t, "image/jpeg", last.MimeType)
	require.Equal(t, "Nice Picture", last.DisplayName)
	require.Equal(t, int64(2*time.Hour/time.Second), last.ExpiresInSec)
	require.EqualValues(t, len(img), last.Size)
	require.Equal(t, img, last.Content)

	// Thumbnail is a 512x384 JPEG (longest side == 512).
	thumbAbs := filepath.Join(env.dir, "attachments", id, "thumb.jpg")
	tf, err := os.Open(thumbAbs)
	require.NoError(t, err)
	thumbImg, err := imaging.Decode(tf)
	require.NoError(t, err)
	require.NoError(t, tf.Close())
	require.Equal(t, 512, thumbImg.Bounds().Dx())
	require.Equal(t, 384, thumbImg.Bounds().Dy())
	require.Equal(t, 512, maxInt(thumbImg.Bounds().Dx(), thumbImg.Bounds().Dy()))

	// Status endpoint.
	statusRec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id, reqOpts{})
	require.Equal(t, http.StatusOK, statusRec.Code)
	status := parseAttachmentData(t, statusRec)
	require.Equal(t, "ready", status.UploadState)
	require.NotNil(t, status.FileID)
	require.Equal(t, *row.UpstreamFileID, *status.FileID)
	require.Equal(t, *row.ExpiresAtMs, *status.ExpiresAtMs)
	require.Equal(t, 1.0, *status.UploadProgress)

	// Thumb endpoint with ETag + If-None-Match 304.
	thumbRec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{})
	require.Equal(t, http.StatusOK, thumbRec.Code)
	require.Equal(t, "image/jpeg", headerValue(thumbRec, "Content-Type"))
	require.Equal(t, "private, max-age=300", headerValue(thumbRec, "Cache-Control"))
	etag := headerValue(thumbRec, "ETag")
	require.NotEmpty(t, etag)
	require.True(t, bytes.HasPrefix(thumbRec.Body.Bytes(), []byte{0xFF, 0xD8}))
	notMod := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{
		Headers: map[string]string{"If-None-Match": etag},
	})
	require.Equal(t, http.StatusNotModified, notMod.Code)
	require.Equal(t, 0, notMod.Body.Len())

	// Raw endpoint supports Range and If-None-Match.
	rawRec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{})
	require.Equal(t, http.StatusOK, rawRec.Code)
	require.Equal(t, img, rawRec.Body.Bytes())
	rawETag := headerValue(rawRec, "ETag")
	require.NotEmpty(t, rawETag)
	raw304 := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{
		Headers: map[string]string{"If-None-Match": rawETag},
	})
	require.Equal(t, http.StatusNotModified, raw304.Code)
	rangeRec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/raw", reqOpts{
		Headers: map[string]string{"Range": "bytes=0-99"},
	})
	require.Equal(t, http.StatusPartialContent, rangeRec.Code)
	require.Equal(t, img[:100], rangeRec.Body.Bytes())
	require.Equal(t, fmt.Sprintf("bytes 0-99/%d", len(img)), headerValue(rangeRec, "Content-Range"))
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func TestTransferToUpstreamIdempotentWhenReadyUpstream(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = time.Hour
	})
	h := testHandler(env.svc)
	id := "01IDEMTRANSFER000000000001"
	content := randomBytes(2048)
	uploadOK(t, h, id, content, reqOpts{})
	ctx := context.Background()
	require.NoError(t, env.svc.TransferToUpstream(ctx, id))
	row1, err := env.svc.GetByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, StateReadyUpstream, row1.UploadState)
	require.NotNil(t, row1.UpstreamFileID)
	require.NotNil(t, row1.ExpiresAtMs)
	require.Equal(t, 1, fake.callCount())

	require.NoError(t, env.svc.TransferToUpstream(ctx, id))
	row2, err := env.svc.GetByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, *row1.UpstreamFileID, *row2.UpstreamFileID)
	require.Equal(t, *row1.ExpiresAtMs, *row2.ExpiresAtMs)
	require.Equal(t, 1, fake.callCount(), "idempotent transfer must not call upstream again")
	var aliasCount int
	require.NoError(t, env.st.SQLDB().QueryRow(
		`SELECT COUNT(*) FROM attachment_file_aliases WHERE client_file_id = ?`, id).Scan(&aliasCount))
	require.Equal(t, 1, aliasCount)
}

func TestTransferMissingLocalOriginalMarksFailed40404(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01MISSINGBLOB000000000001"
	uploadOK(t, h, id, []byte("hello"), reqOpts{})
	require.NoError(t, os.Remove(filepath.Join(env.dir, "attachments", id, "blob.bin")))

	err := env.svc.TransferToUpstream(context.Background(), id)
	require.Error(t, err)
	var nre *NonRetryableError
	require.ErrorAs(t, err, &nre)
	require.True(t, errors.Is(err, ErrLocalOriginalGone))
	row, gerr := env.svc.GetByID(context.Background(), id)
	require.NoError(t, gerr)
	require.Equal(t, StateFailed, row.UploadState)
	require.NotNil(t, row.ErrorCode)
	require.Equal(t, CodeAttachmentNotFound, *row.ErrorCode)
	require.Equal(t, 0, fake.callCount())
}

func TestTransferRetryableErrorMarksReadyLocalAndRetries(t *testing.T) {
	var seen atomic.Int32
	fake := &fakeUpstream{}
	fake.fn = func(ctx context.Context, call int, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error) {
		if call == 1 {
			return "", "", 0, &UpstreamHTTPError{HTTPStatus: 503, Code: 50005, Msg: "temporarily unavailable", Retryable: true}
		}
		data, err := io.ReadAll(content)
		if err != nil {
			return "", "", 0, err
		}
		seen.Store(int32(len(data)))
		return "f_retry_ok", "http://fake/api/v1/files/f_retry_ok", 0, nil
	}
	env := newTestEnv(t, func(c *Config) {
		c.Upstream = fake
		c.UpstreamFileTTL = time.Hour
	})
	h := testHandler(env.svc)
	id := "01RETRYABLE00000000000001"
	content := randomBytes(512)
	uploadOK(t, h, id, content, reqOpts{})
	ctx := context.Background()

	err := env.svc.TransferToUpstream(ctx, id)
	require.Error(t, err)
	row, gerr := env.svc.GetByID(ctx, id)
	require.NoError(t, gerr)
	require.Equal(t, StateReadyLocal, row.UploadState)
	require.NotNil(t, row.ErrorCode)
	require.Equal(t, 50005, *row.ErrorCode)
	require.Equal(t, 1, fake.callCount())

	require.NoError(t, env.svc.TransferToUpstream(ctx, id))
	row2, gerr := env.svc.GetByID(ctx, id)
	require.NoError(t, gerr)
	require.Equal(t, StateReadyUpstream, row2.UploadState)
	require.NotNil(t, row2.UpstreamFileID)
	require.Equal(t, "f_retry_ok", *row2.UpstreamFileID)
	require.Nil(t, row2.ErrorCode)
	require.Equal(t, 2, fake.callCount())
	require.EqualValues(t, len(content), seen.Load())
}

func TestTransferNonRetryableMarksFailedAndWorkerCancels(t *testing.T) {
	fake := &fakeUpstream{}
	fake.fn = func(ctx context.Context, call int, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error) {
		return "", "", 0, &UpstreamHTTPError{HTTPStatus: 400, Code: 40001, Msg: "unsupported file type", Retryable: false}
	}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01NONRETRY000000000000001"
	uploadOK(t, h, id, []byte("abc"), reqOpts{})
	ctx := context.Background()
	err := env.svc.TransferToUpstream(ctx, id)
	require.Error(t, err)
	var nre *NonRetryableError
	require.ErrorAs(t, err, &nre)
	row, gerr := env.svc.GetByID(ctx, id)
	require.NoError(t, gerr)
	require.Equal(t, StateFailed, row.UploadState)
	require.NotNil(t, row.ErrorCode)
	require.Equal(t, 40001, *row.ErrorCode)
	require.NotNil(t, row.ErrorMsg)
	require.Contains(t, *row.ErrorMsg, "unsupported file type")

	w := &UploadWorker{Svc: env.svc}
	job := &river.Job[jobs.AttachmentUploadArgs]{Args: jobs.AttachmentUploadArgs{
		ClientFileID: id,
		UploadEpoch:  row.UploadEpoch,
		Reason:       "upload",
	}}
	werr := w.Work(ctx, job)
	require.Error(t, werr)
	var jce *river.JobCancelError
	require.ErrorAs(t, werr, &jce)
	require.Equal(t, 2, fake.callCount(), "worker cancels after one retry-free transfer attempt")
}

func TestWorkerNilServiceAndStaleEpoch(t *testing.T) {
	var w *UploadWorker
	err := w.Work(context.Background(), &river.Job[jobs.AttachmentUploadArgs]{})
	require.Error(t, err)
	var jce *river.JobCancelError
	require.ErrorAs(t, err, &jce)

	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01STALEEPOCH00000000000001"
	uploadOK(t, h, id, []byte("abc"), reqOpts{})
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.EqualValues(t, 1, row.UploadEpoch)
	require.NoError(t, env.svc.transferToUpstreamEpoch(context.Background(), id, 999))
	after, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyLocal, after.UploadState)
	require.Equal(t, 0, fake.callCount())
}

func TestThumbnailNonImageReturns404Code40404(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01NONIMAGE0000000000000001"
	uploadOK(t, h, id, []byte("plain text file"), reqOpts{
		Headers: map[string]string{"X-File-Name": "notes.txt", "X-Mime-Type": "text/plain"},
	})
	rec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{})
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	envl := parseEnvelope(t, rec)
	require.Equal(t, 40404, envl.Code)
	require.Equal(t, "THUMBNAIL_UNAVAILABLE", envl.Details["reason"])

	require.NoError(t, env.svc.TransferToUpstream(context.Background(), id))
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyUpstream, row.UploadState)
	require.Nil(t, row.ThumbPath)
	rec2 := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{})
	require.Equal(t, http.StatusNotFound, rec2.Code)
	require.Equal(t, 40404, parseEnvelope(t, rec2).Code)
}

func TestThumbnailCorruptImageDegradesButTransferSucceeds(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01CORRUPTIMG000000000001"
	garbage := []byte("not a real jpeg but claims image/jpeg")
	uploadOK(t, h, id, garbage, reqOpts{
		Headers: map[string]string{"X-File-Name": "bad.jpg", "X-Mime-Type": "image/jpeg"},
	})
	require.NoError(t, env.svc.TransferToUpstream(context.Background(), id))
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, StateReadyUpstream, row.UploadState)
	require.Nil(t, row.ThumbPath)
	require.NotNil(t, row.UpstreamFileID)
	_, statErr := os.Stat(filepath.Join(env.dir, "attachments", id, "thumb.jpg"))
	require.True(t, os.IsNotExist(statErr))

	rec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{})
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, 40404, parseEnvelope(t, rec).Code)
}

func TestThumbnailOversizedPixelBombSkipped(t *testing.T) {
	fake := &fakeUpstream{}
	env := newTestEnv(t, func(c *Config) { c.Upstream = fake })
	h := testHandler(env.svc)
	id := "01PIXELBOMB00000000000001"
	bomb := craftJPEGHeader(20000, 20000)
	cfg, _, err := image.DecodeConfig(bytes.NewReader(bomb))
	require.NoError(t, err)
	require.Equal(t, 20000, cfg.Width)
	require.Equal(t, 20000, cfg.Height)

	uploadOK(t, h, id, bomb, reqOpts{
		Headers: map[string]string{"X-File-Name": "bomb.jpg", "X-Mime-Type": "image/jpeg"},
	})
	require.NoError(t, env.svc.TransferToUpstream(context.Background(), id))
	row, gerr := env.svc.GetByID(context.Background(), id)
	require.NoError(t, gerr)
	require.Equal(t, StateReadyUpstream, row.UploadState)
	require.NotNil(t, row.UpstreamFileID)
	require.Nil(t, row.ThumbPath)
	_, statErr := os.Stat(filepath.Join(env.dir, "attachments", id, "thumb.jpg"))
	require.True(t, os.IsNotExist(statErr))
}

func TestLazyThumbnailGeneratedOnThumbGetAndPersisted(t *testing.T) {
	env := newTestEnv(t, nil)
	h := testHandler(env.svc)
	id := "01LAZYTHUMB00000000000001"
	img := jpegBytes(t, 640, 480)
	uploadOK(t, h, id, img, reqOpts{
		Headers: map[string]string{"X-File-Name": "lazy.jpg", "X-Mime-Type": "image/jpeg"},
	})
	rec := doRequest(t, h, http.MethodGet, "/api/v1/attachments/"+id+"/thumb", reqOpts{})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "image/jpeg", headerValue(rec, "Content-Type"))
	row, err := env.svc.GetByID(context.Background(), id)
	require.NoError(t, err)
	require.NotNil(t, row.ThumbPath)
	require.Equal(t, filepath.ToSlash(filepath.Join("attachments", id, "thumb.jpg")), *row.ThumbPath)

	// Decode to ensure longest side is 512 (640x480 -> 512x384).
	tf, err := os.Open(filepath.Join(env.dir, "attachments", id, "thumb.jpg"))
	require.NoError(t, err)
	defer tf.Close()
	im, err := imaging.Decode(tf)
	require.NoError(t, err)
	require.Equal(t, 512, im.Bounds().Dx())
	require.Equal(t, 384, im.Bounds().Dy())
}

type simpleToken string

func (s simpleToken) Token() (string, error) { return string(s), nil }

type reloadableToken struct {
	mu  sync.Mutex
	cur string
	new string
}

func (r *reloadableToken) Token() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cur, nil
}

func (r *reloadableToken) Reload() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cur = r.new
	return r.cur, nil
}

func TestUpstreamHTTPClientStreamsMultipartAndParsesResponseSchema(t *testing.T) {
	var gotAuth, gotPath, gotName, gotExpires, gotFilename, gotMime, gotFieldOrder string
	var gotContent []byte
	var mu sync.Mutex
	content := randomBytes(64 * 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		path := r.Method + " " + r.URL.Path
		mr, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		var order []string
		var localName, localExpires, localFilename, localMime string
		var localContent []byte
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			order = append(order, part.FormName())
			data, _ := io.ReadAll(part)
			switch part.FormName() {
			case "name":
				localName = string(data)
			case "expires_in_sec":
				localExpires = string(data)
			case "file":
				localFilename = part.FileName()
				localMime = part.Header.Get("Content-Type")
				localContent = data
			}
			_ = part.Close()
		}
		mu.Lock()
		gotAuth = auth
		gotPath = path
		gotName = localName
		gotExpires = localExpires
		gotFilename = localFilename
		gotMime = localMime
		gotContent = localContent
		gotFieldOrder = strings.Join(order, ",")
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0,
			"msg":  "ok",
			"data": map[string]any{
				"id":         "f_upstream123",
				"name":       localName,
				"media_type": "image/jpeg",
				"size":       len(content),
				"created_at": "2026-12-29T00:00:00.000Z",
				"expires_at": "2026-12-30T01:02:03.000Z",
			},
			"request_id": "req-up",
		})
	}))
	defer srv.Close()

	client := NewUpstreamFileClient(srv.URL, simpleToken("tok-secret"), nil)
	defer client.Close()
	fileID, upURL, expiresAt, err := client.UploadFile(context.Background(), "photo.jpg", "image/jpeg",
		bytes.NewReader(content), int64(len(content)), UploadOptions{DisplayName: "My Photo", ExpiresInSec: 3600})
	require.NoError(t, err)
	require.Equal(t, "f_upstream123", fileID)
	require.Equal(t, srv.URL+"/api/v1/files/f_upstream123", upURL)
	wantExp, err := time.Parse(time.RFC3339Nano, "2026-12-30T01:02:03.000Z")
	require.NoError(t, err)
	require.Equal(t, wantExp.UnixMilli(), expiresAt)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, "Bearer tok-secret", gotAuth)
	require.Equal(t, "POST /api/v1/files", gotPath)
	require.Equal(t, "My Photo", gotName)
	require.Equal(t, "3600", gotExpires)
	require.Equal(t, "photo.jpg", gotFilename)
	require.Equal(t, "image/jpeg", gotMime)
	require.Equal(t, content, gotContent)
	require.Equal(t, "name,expires_in_sec,file", gotFieldOrder, "text fields must precede the file part")
}

func TestUpstreamHTTPClient401ReloadableTokenMarksRetryable(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer new-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 40112, "msg": "unauthorized", "data": nil, "request_id": "r1"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0, "msg": "ok", "request_id": "r2",
			"data": map[string]any{"id": "f_ok", "name": "a.bin", "media_type": "application/octet-stream", "size": 3, "created_at": "2026-12-29T00:00:00Z"},
		})
	}))
	defer srv.Close()

	tokens := &reloadableToken{cur: "old-token", new: "new-token"}
	client := NewUpstreamFileClient(srv.URL, tokens, nil)
	defer client.Close()

	_, _, _, err := client.UploadFile(context.Background(), "a.bin", "application/octet-stream",
		bytes.NewReader([]byte("abc")), 3, UploadOptions{})
	require.Error(t, err)
	var uhe *UpstreamHTTPError
	require.ErrorAs(t, err, &uhe)
	require.Equal(t, http.StatusUnauthorized, uhe.HTTPStatus)
	require.True(t, uhe.Retryable)
	require.EqualValues(t, 1, calls.Load(), "stream must not be replayed blindly on 401")

	// Next attempt uses the reloaded token and succeeds.
	fid, _, _, err := client.UploadFile(context.Background(), "a.bin", "application/octet-stream",
		bytes.NewReader([]byte("abc")), 3, UploadOptions{})
	require.NoError(t, err)
	require.Equal(t, "f_ok", fid)
	require.EqualValues(t, 2, calls.Load())
}

func TestUpstreamHTTPClientNonReloadable401AndErrorClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("X-Test-Mode") {
		default:
		}
		if strings.Contains(r.Header.Get("Authorization"), "unauth") {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 40112, "msg": "unauthorized"})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 40001, "msg": "bad request"})
	}))
	defer srv.Close()

	client := NewUpstreamFileClient(srv.URL, simpleToken("unauth"), nil)
	defer client.Close()
	_, _, _, err := client.UploadFile(context.Background(), "a.bin", "application/octet-stream", bytes.NewReader([]byte("x")), 1, UploadOptions{})
	var uhe *UpstreamHTTPError
	require.ErrorAs(t, err, &uhe)
	require.Equal(t, http.StatusUnauthorized, uhe.HTTPStatus)
	require.False(t, uhe.Retryable)

	client2 := NewUpstreamFileClient(srv.URL, simpleToken("tok"), nil)
	defer client2.Close()
	_, _, _, err = client2.UploadFile(context.Background(), "a.bin", "application/octet-stream", bytes.NewReader([]byte("x")), 1, UploadOptions{})
	require.ErrorAs(t, err, &uhe)
	require.Equal(t, http.StatusBadRequest, uhe.HTTPStatus)
	require.False(t, uhe.Retryable)

	// 5xx is retryable.
	srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":50001,"msg":"internal"}`))
	}))
	defer srv500.Close()
	client3 := NewUpstreamFileClient(srv500.URL, simpleToken("tok"), nil)
	defer client3.Close()
	_, _, _, err = client3.UploadFile(context.Background(), "a.bin", "application/octet-stream", bytes.NewReader([]byte("x")), 1, UploadOptions{})
	require.ErrorAs(t, err, &uhe)
	require.Equal(t, http.StatusInternalServerError, uhe.HTTPStatus)
	require.True(t, uhe.Retryable)
}

func TestUpstreamHTTPClientCancelMidStreamReturnsPromptly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 4096)
		for {
			if _, err := r.Body.Read(buf); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}))
	defer srv.Close()
	client := NewUpstreamFileClient(srv.URL, simpleToken("tok"), nil)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	big := bytes.NewReader(randomBytes(4 << 20))
	start := time.Now()
	_, _, _, err := client.UploadFile(ctx, "big.bin", "application/octet-stream", big, int64(big.Len()), UploadOptions{})
	require.Error(t, err)
	require.Less(t, time.Since(start), 3*time.Second)
}

func TestGoleakUploadTransferLifecycle(t *testing.T) {
	baseline := goleak.IgnoreCurrent()
	dir := t.TempDir()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st))
	fake := &fakeUpstream{}
	svc, err := NewService(st, Config{DataDir: dir, Upstream: fake, UpstreamFileTTL: time.Hour})
	require.NoError(t, err)

	workers := river.NewWorkers()
	RegisterWorkers(workers, svc)
	rcfg := jobs.DefaultRiverConfig(workers)
	rcfg.FetchCooldown = 5 * time.Millisecond
	rcfg.FetchPollInterval = 25 * time.Millisecond
	rcfg.SoftStopTimeout = 2 * time.Second
	rc, err := jobs.NewRiverClient(st.Driver(), st.SQLDB(), rcfg)
	require.NoError(t, err)
	svc.SetRiverClient(rc)
	require.NoError(t, rc.Start(ctx))

	h := testHandler(svc)
	id := "01GOLEAK000000000000000001"
	uploadOK(t, h, id, randomBytes(128), reqOpts{})
	waitFor(t, 5*time.Second, "ready_upstream in goleak test", func() bool {
		row, gerr := svc.GetByID(ctx, id)
		return gerr == nil && row.UploadState == StateReadyUpstream
	})

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, jobs.StopAndWait(stopCtx, rc))
	svc.Close()
	require.NoError(t, st.Close())
	goleak.VerifyNone(t, baseline)
}
