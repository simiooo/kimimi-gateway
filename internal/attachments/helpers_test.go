package attachments

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var (
	userA = tenancy.Principal{UserID: "user-a", SystemRole: tenancy.SystemRoleMember}
	userB = tenancy.Principal{UserID: "user-b", SystemRole: tenancy.SystemRoleMember}
	admin = tenancy.Principal{UserID: "admin-1", SystemRole: tenancy.SystemRoleAdmin}
)

type testEnv struct {
	t   *testing.T
	dir string
	st  *store.Store
	svc *Service
}

func newTestEnv(t *testing.T, mutate func(*Config)) *testEnv {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st))
	cfg := Config{DataDir: dir, Now: time.Now}
	if mutate != nil {
		mutate(&cfg)
	}
	if cfg.DataDir == "" {
		cfg.DataDir = dir
	}
	svc, err := NewService(st, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		svc.Close()
		require.NoError(t, st.Close())
	})
	return &testEnv{t: t, dir: dir, st: st, svc: svc}
}

func startRiver(t *testing.T, env *testEnv, svc *Service) *river.Client[*sql.Tx] {
	t.Helper()
	workers := river.NewWorkers()
	RegisterWorkers(workers, svc)
	cfg := jobs.DefaultRiverConfig(workers)
	cfg.FetchCooldown = 5 * time.Millisecond
	cfg.FetchPollInterval = 25 * time.Millisecond
	cfg.SoftStopTimeout = 2 * time.Second
	client, err := jobs.NewRiverClient(env.st.Driver(), env.st.SQLDB(), cfg)
	require.NoError(t, err)
	svc.SetRiverClient(client)
	require.NoError(t, client.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, jobs.StopAndWait(ctx, client))
	})
	return client
}

func newUnstartedRiverClient(t *testing.T, env *testEnv, svc *Service) *river.Client[*sql.Tx] {
	t.Helper()
	workers := river.NewWorkers()
	RegisterWorkers(workers, svc)
	cfg := jobs.DefaultRiverConfig(workers)
	client, err := jobs.NewRiverClient(env.st.Driver(), env.st.SQLDB(), cfg)
	require.NoError(t, err)
	svc.SetRiverClient(client)
	return client
}

type fakeUpload struct {
	FileName     string
	MimeType     string
	DisplayName  string
	ExpiresInSec int64
	Size         int64
	Content      []byte
}

type fakeUpstream struct {
	mu      sync.Mutex
	calls   int
	nextID  int
	uploads []fakeUpload
	fn      func(ctx context.Context, call int, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error)
}

func (f *fakeUpstream) UploadFile(ctx context.Context, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	fn := f.fn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, call, filename, mimeType, content, size, opts)
	}
	data, err := io.ReadAll(content)
	if err != nil {
		return "", "", 0, err
	}
	f.mu.Lock()
	f.nextID++
	id := fmt.Sprintf("f_fake%d", f.nextID)
	f.uploads = append(f.uploads, fakeUpload{
		FileName:     filename,
		MimeType:     mimeType,
		DisplayName:  opts.DisplayName,
		ExpiresInSec: opts.ExpiresInSec,
		Size:         size,
		Content:      data,
	})
	f.mu.Unlock()
	return id, "http://fake-upstream/api/v1/files/" + id, 0, nil
}

func (f *fakeUpstream) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeUpstream) lastUpload() fakeUpload {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.uploads) == 0 {
		return fakeUpload{}
	}
	return f.uploads[len(f.uploads)-1]
}

func (f *fakeUpstream) uploadCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.uploads)
}

func testHandler(svc *Service) http.Handler {
	return NewHandler(svc, func(r *http.Request) (tenancy.Principal, bool) {
		switch r.Header.Get("X-Test-Principal") {
		case "user-b":
			return userB, true
		case "admin":
			return admin, true
		case "ops-admin":
			return admin, true
		case "none":
			return tenancy.Principal{}, false
		default:
			return userA, true
		}
	})
}

type opaqueReader struct{ r io.Reader }

func (o *opaqueReader) Read(p []byte) (int, error) { return o.r.Read(p) }

type reqOpts struct {
	Principal string
	Headers   map[string]string
	Query     string
	Body      []byte
	Reader    io.Reader
	Chunked   bool
}

func doRequest(t *testing.T, h http.Handler, method, target string, opts reqOpts) *httptest.ResponseRecorder {
	t.Helper()
	var body io.Reader
	switch {
	case opts.Reader != nil:
		body = opts.Reader
	case opts.Body != nil:
		body = bytes.NewReader(opts.Body)
	}
	url := target
	if opts.Query != "" {
		url += "?" + opts.Query
	}
	req := httptest.NewRequest(method, url, body)
	if opts.Chunked {
		req.ContentLength = -1
		req.Body = io.NopCloser(&opaqueReader{r: body})
	}
	if opts.Principal != "" {
		req.Header.Set("X-Test-Principal", opts.Principal)
	}
	for k, v := range opts.Headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

type envelopeResp struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	RequestID string          `json:"request_id"`
	Details   map[string]any  `json:"details"`
}

func parseEnvelope(t *testing.T, rec *httptest.ResponseRecorder) envelopeResp {
	t.Helper()
	var env envelopeResp
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env), "body=%s", rec.Body.String())
	return env
}

type attachmentDataResp struct {
	ClientFileID   string   `json:"client_file_id"`
	Size           *int64   `json:"size"`
	BytesReceived  *int64   `json:"bytes_received"`
	UploadOffset   int64    `json:"upload_offset"`
	Sha256         *string  `json:"sha256"`
	UploadState    string   `json:"upload_state"`
	FileID         *string  `json:"file_id"`
	UpstreamFileID *string  `json:"upstream_file_id"`
	Name           *string  `json:"name"`
	MediaType      *string  `json:"media_type"`
	Kind           *string  `json:"kind"`
	ExpiresAtMs    *int64   `json:"expires_at_ms"`
	UploadProgress *float64 `json:"upload_progress"`
	Error          *struct {
		Code      int    `json:"code"`
		Message   string `json:"message"`
		Retryable bool   `json:"retryable"`
	} `json:"error"`
}

func parseAttachmentData(t *testing.T, rec *httptest.ResponseRecorder) attachmentDataResp {
	t.Helper()
	env := parseEnvelope(t, rec)
	require.Equal(t, 0, env.Code, "body=%s", rec.Body.String())
	var data attachmentDataResp
	require.NoError(t, json.Unmarshal(env.Data, &data), "body=%s", rec.Body.String())
	return data
}

func uploadOK(t *testing.T, h http.Handler, id string, body []byte, opts reqOpts) attachmentDataResp {
	t.Helper()
	if opts.Body == nil && opts.Reader == nil {
		opts.Body = body
	}
	rec := doRequest(t, h, http.MethodPut, "/api/v1/attachments/"+id, opts)
	require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
	return parseAttachmentData(t, rec)
}

func jpegBytes(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	draw.Draw(img, img.Bounds(), &image.Uniform{C: color.RGBA{R: 30, G: 120, B: 220, A: 255}}, image.Point{}, draw.Src)
	draw.Draw(img, image.Rect(0, 0, w/2, h/2), &image.Uniform{C: color.RGBA{R: 220, G: 60, B: 30, A: 255}}, image.Point{}, draw.Src)
	var buf bytes.Buffer
	require.NoError(t, jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90}))
	return buf.Bytes()
}

// craftJPEGHeader builds a minimal JPEG header with arbitrary SOF0 dimensions
// so DecodeConfig reports huge dimensions without decoding pixel data.
func craftJPEGHeader(width, height int) []byte {
	buf := []byte{0xFF, 0xD8}
	// APP0 JFIF minimal
	buf = append(buf, 0xFF, 0xE0, 0x00, 0x10)
	buf = append(buf, []byte("JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00")...)
	// SOF0 marker with 3 components
	sof := []byte{
		0xFF, 0xC0, 0x00, 0x11,
		0x08,
		byte(height >> 8), byte(height),
		byte(width >> 8), byte(width),
		0x03,
		0x01, 0x11, 0x00,
		0x02, 0x11, 0x00,
		0x03, 0x11, 0x00,
	}
	buf = append(buf, sof...)
	buf = append(buf, 0xFF, 0xD9)
	return buf
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	x := uint32(0x9E3779B9)
	for i := range b {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		b[i] = byte(x)
	}
	return b
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func headerValue(rec *httptest.ResponseRecorder, key string) string {
	return rec.Header().Get(key)
}
