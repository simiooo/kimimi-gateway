package preview

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

type testEnvelope struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	RequestID string          `json:"request_id"`
	Details   map[string]any  `json:"details"`
}

type handlerFixture struct {
	t        *testing.T
	tmp      string
	root     string
	resolver *staticResolver
	clock    *testClock
	svc      *Service
	handler  http.Handler

	userMu  sync.RWMutex
	userID  string
	isAdmin bool
}

func newHandlerFixture(t *testing.T, mutate func(*Config), opts ...HandlerOption) *handlerFixture {
	t.Helper()
	tmp := t.TempDir()
	root := filepath.Join(tmp, "proj")
	mustMkdir(t, root)
	resolver := newStaticResolver(root)
	clock := newTestClock(time.Unix(1700000000, 0))
	cfg := Config{
		SecretKey:            testSignerKey(),
		ProjectRootsResolver: resolver.resolve,
		Now:                  clock.Now,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	svc, err := NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	f := &handlerFixture{t: t, tmp: tmp, root: root, resolver: resolver, clock: clock, svc: svc, userID: "u1", isAdmin: false}
	allOpts := []HandlerOption{WithUserContext(func(r *http.Request) (string, bool) {
		f.userMu.RLock()
		defer f.userMu.RUnlock()
		return f.userID, f.isAdmin
	})}
	allOpts = append(allOpts, opts...)
	f.handler = NewHandler(svc, allOpts...)
	return f
}

func (f *handlerFixture) setUser(id string, admin bool) {
	f.userMu.Lock()
	defer f.userMu.Unlock()
	f.userID = id
	f.isAdmin = admin
}

func (f *handlerFixture) writeFile(rel string, content []byte) string {
	f.t.Helper()
	path := filepath.Join(f.root, filepath.FromSlash(rel))
	writeTestFile(f.t, path, content)
	return path
}

func (f *handlerFixture) do(req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

func (f *handlerFixture) manifestBody(path string) map[string]any {
	return map[string]any{
		"target": map[string]any{
			"kind": "source",
			"source": map[string]any{
				"kind": "session_path",
				"path": path,
			},
		},
	}
}

func (f *handlerFixture) postManifest(body any) *httptest.ResponseRecorder {
	f.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		f.t.Fatalf("marshal body: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/preview/manifest", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	return f.do(req)
}

func (f *handlerFixture) manifestFor(path string) *gen.PreviewManifest {
	f.t.Helper()
	rec := f.postManifest(f.manifestBody(path))
	if rec.Code != http.StatusOK {
		f.t.Fatalf("manifest status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(f.t, rec)
	var m gen.PreviewManifest
	if err := json.Unmarshal(env.Data, &m); err != nil {
		f.t.Fatalf("unmarshal manifest: %v body=%s", err, string(env.Data))
	}
	return &m
}

func (f *handlerFixture) ticketFor(path string) string {
	f.t.Helper()
	m := f.manifestFor(path)
	var rawURL string
	switch {
	case m.Artifacts.Text != nil && m.Artifacts.Text.Url != nil:
		rawURL = *m.Artifacts.Text.Url
	case m.Artifacts.ImageOriginal != nil && m.Artifacts.ImageOriginal.Url != nil:
		rawURL = *m.Artifacts.ImageOriginal.Url
	case m.Artifacts.Download != nil && m.Artifacts.Download.Url != nil:
		rawURL = *m.Artifacts.Download.Url
	default:
		f.t.Fatalf("manifest for %s has no artifact URL: %+v", path, m.Artifacts)
	}
	return ticketFromURL(f.t, rawURL)
}

func decodeEnvelope(t *testing.T, rec *httptest.ResponseRecorder) testEnvelope {
	t.Helper()
	var env testEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode envelope: %v body=%s", err, rec.Body.String())
	}
	return env
}

func (f *handlerFixture) getStream(rawURL string, headers map[string]string) *httptest.ResponseRecorder {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodGet, rawURL, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return f.do(req)
}

func TestHandlerManifestEnvelopeOK(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("docs/README.md", []byte("# Hi\n"))
	raw, _ := json.Marshal(f.manifestBody(file))
	req := httptest.NewRequest(http.MethodPost, "/api/v1/preview/manifest", bytes.NewReader(raw))
	req.Header.Set("X-Request-ID", "req-abc-123")
	rec := f.do(req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Request-ID"); got != "req-abc-123" {
		t.Fatalf("X-Request-ID=%q", got)
	}
	var generic map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &generic); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, key := range []string{"code", "msg", "data", "request_id"} {
		if _, ok := generic[key]; !ok {
			t.Fatalf("envelope missing %q: %s", key, rec.Body.String())
		}
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 0 || env.Msg != "ok" || env.RequestID != "req-abc-123" {
		t.Fatalf("envelope=%+v", env)
	}
	m := f.manifestFor(file)
	if m.Kind != gen.Markdown {
		t.Fatalf("kind=%s", m.Kind)
	}
	if m.Artifacts.Text == nil || m.Artifacts.Text.Url == nil ||
		!strings.HasPrefix(*m.Artifacts.Text.Url, "/api/v1/preview/file?ticket=") {
		t.Fatalf("artifact URL=%+v", m.Artifacts.Text)
	}
}

func TestHandlerManifestGeneratesRequestID(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("a.md", []byte("# a"))
	rec := f.postManifest(f.manifestBody(file))
	env := decodeEnvelope(t, rec)
	if env.RequestID == "" {
		t.Fatalf("request_id should be generated")
	}
	if rec.Header().Get("X-Request-ID") != env.RequestID {
		t.Fatalf("header/body request_id mismatch")
	}
}

func TestHandlerManifestForbiddenOutsideRootNoLeak(t *testing.T) {
	f := newHandlerFixture(t, nil)
	outsideDir := filepath.Join(f.tmp, "other-user-private-dir")
	writeTestFile(t, filepath.Join(outsideDir, "secret.txt"), []byte("secret"))
	rec := f.postManifest(f.manifestBody(filepath.Join(outsideDir, "secret.txt")))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 42007 || env.Details["reason"] != "PATH_OUTSIDE_ROOTS" {
		t.Fatalf("envelope=%+v", env)
	}
	body := rec.Body.String()
	for _, leak := range []string{f.root, outsideDir, "other-user-private-dir"} {
		if strings.Contains(body, leak) {
			t.Fatalf("response leaked path %q: %s", leak, body)
		}
	}
}

func TestHandlerManifestSensitiveFile403(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile(".env", []byte("SECRET=1"))
	rec := f.postManifest(f.manifestBody(file))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 42007 || env.Details["reason"] != "SENSITIVE_FILE" || env.Details["file"] != ".env" {
		t.Fatalf("envelope=%+v", env)
	}
	if strings.Contains(rec.Body.String(), f.root) {
		t.Fatalf("response leaked root path")
	}
}

func TestHandlerManifestSensitiveDir403(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile(".ssh/config", []byte("Host *"))
	rec := f.postManifest(f.manifestBody(file))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 42007 || env.Details["reason"] != "SENSITIVE_DIR" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerManifestNotFound404(t *testing.T) {
	f := newHandlerFixture(t, nil)
	rec := f.postManifest(f.manifestBody(filepath.Join(f.root, "missing.md")))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40401 || env.Details["reason"] != "file_not_found" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerManifestDirectory400(t *testing.T) {
	f := newHandlerFixture(t, nil)
	dir := filepath.Join(f.root, "folder")
	mustMkdir(t, dir)
	rec := f.postManifest(f.manifestBody(dir))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40001 || env.Details["reason"] != "path_is_directory" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerManifestImageTooLarge413(t *testing.T) {
	f := newHandlerFixture(t, func(cfg *Config) {
		cfg.MaxImageBytes = 32
	})
	file := f.writeFile("big.png", append([]byte{0x89, 'P', 'N', 'G'}, bytes.Repeat([]byte{2}, 100)...))
	rec := f.postManifest(f.manifestBody(file))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 42008 || env.Details["reason"] != "image_too_large" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerManifestFlatTargetCompat(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("main.go", []byte("package main\n"))
	body := map[string]any{
		"kind": "source",
		"source": map[string]any{
			"kind": "session_path",
			"path": file,
		},
	}
	rec := f.postManifest(body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	var m gen.PreviewManifest
	if err := json.Unmarshal(env.Data, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if m.Kind != gen.Source {
		t.Fatalf("kind=%s", m.Kind)
	}
}

func TestHandlerManifestValidationErrors(t *testing.T) {
	f := newHandlerFixture(t, nil)
	rec := f.postManifest(map[string]any{})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing target status=%d", rec.Code)
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40001 || env.Details["reason"] != "missing_target" {
		t.Fatalf("envelope=%+v", env)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/preview/manifest", strings.NewReader("{bad json"))
	rec = f.do(req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid json status=%d", rec.Code)
	}
	env = decodeEnvelope(t, rec)
	if env.Code != 40001 || env.Details["reason"] != "invalid_json" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerManifestUnauthorized(t *testing.T) {
	f := newHandlerFixture(t, nil)
	f.setUser("", false)
	file := f.writeFile("a.md", []byte("# a"))
	rec := f.postManifest(f.manifestBody(file))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40101 || env.Details["reason"] != "unauthorized" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerDefaultUserContextUnauthorized(t *testing.T) {
	f := newHandlerFixture(t, nil, WithUserContext(nil))
	h := NewHandler(f.svc)
	file := f.writeFile("a.md", []byte("# a"))
	raw, _ := json.Marshal(f.manifestBody(file))
	req := httptest.NewRequest(http.MethodPost, "/api/v1/preview/manifest", bytes.NewReader(raw))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("default handler without principal status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandlerRoutesNotFoundAndMethodNotAllowed(t *testing.T) {
	f := newHandlerFixture(t, nil)
	rec := f.do(httptest.NewRequest(http.MethodGet, "/api/v1/preview/manifest", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET manifest status=%d", rec.Code)
	}
	if env := decodeEnvelope(t, rec); env.Code != 40500 || env.Details["reason"] != "METHOD_NOT_ALLOWED" {
		t.Fatalf("envelope=%+v", env)
	}
	rec = f.do(httptest.NewRequest(http.MethodPost, "/api/v1/preview/file", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST file status=%d", rec.Code)
	}
	rec = f.do(httptest.NewRequest(http.MethodGet, "/api/v1/preview/unknown", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown route status=%d", rec.Code)
	}
	if env := decodeEnvelope(t, rec); env.Code != 40400 || env.Details["reason"] != "ROUTE_NOT_FOUND" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerStreamFull200(t *testing.T) {
	f := newHandlerFixture(t, nil)
	const content = "hello world"
	file := f.writeFile("notes.txt", []byte(content))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != content {
		t.Fatalf("body=%q want %q", rec.Body.String(), content)
	}
	hdr := rec.Header()
	if hdr.Get("Content-Length") != "11" {
		t.Fatalf("Content-Length=%q", hdr.Get("Content-Length"))
	}
	if got := hdr.Get("Content-Type"); got != "text/plain; charset=utf-8" {
		t.Fatalf("Content-Type=%q", got)
	}
	if hdr.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("X-Content-Type-Options=%q", hdr.Get("X-Content-Type-Options"))
	}
	if hdr.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("Accept-Ranges=%q", hdr.Get("Accept-Ranges"))
	}
	etag := hdr.Get("ETag")
	if !strings.HasPrefix(etag, `"`) || !strings.HasSuffix(etag, `"`) {
		t.Fatalf("ETag=%q should be quoted", etag)
	}
	if etag != FileETag(int64(len(content)), mTimeMs(file)) {
		t.Fatalf("ETag=%q want %q", etag, FileETag(int64(len(content)), mTimeMs(file)))
	}
	if hdr.Get("Last-Modified") == "" {
		t.Fatalf("Last-Modified missing")
	}
	if !strings.Contains(hdr.Get("Cache-Control"), "private") {
		t.Fatalf("Cache-Control=%q", hdr.Get("Cache-Control"))
	}
}

func TestHandlerStreamMarkdownHeaders(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("README.md", []byte("# Title\n"))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/markdown; charset=utf-8" {
		t.Fatalf("Content-Type=%q", got)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff")
	}
	if rec.Body.String() != "# Title\n" {
		t.Fatalf("body=%q", rec.Body.String())
	}
}

func TestHandlerStreamSVGHeaders(t *testing.T) {
	f := newHandlerFixture(t, nil)
	content := `<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`
	file := f.writeFile("icon.svg", []byte(content))
	m := f.manifestFor(file)
	if m.Artifacts.AdditionalProperties["is_svg"] != true {
		t.Fatalf("is_svg missing in manifest: %v", m.Artifacts.AdditionalProperties)
	}
	ticket := ticketFromURL(t, *m.Artifacts.ImageOriginal.Url)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	hdr := rec.Header()
	if got := hdr.Get("Content-Type"); got != "image/svg+xml" {
		t.Fatalf("Content-Type=%q", got)
	}
	if got := hdr.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options=%q", got)
	}
	if got := hdr.Get("Content-Security-Policy"); got != "default-src 'none'; style-src 'unsafe-inline'" {
		t.Fatalf("CSP=%q", got)
	}
	if rec.Body.String() != content {
		t.Fatalf("body mismatch")
	}
}

func TestHandlerStreamImageHeaders(t *testing.T) {
	f := newHandlerFixture(t, nil)
	data := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x01}
	file := f.writeFile("pic.png", data)
	m := f.manifestFor(file)
	if m.Artifacts.ImageOriginal == nil || m.Artifacts.ImageOriginal.Url == nil {
		t.Fatalf("image_original missing")
	}
	rec := f.getStream(*m.Artifacts.ImageOriginal.Url, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "image/png" {
		t.Fatalf("Content-Type=%q", got)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff")
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("body bytes mismatch")
	}
}

func runRangeCase(t *testing.T, header, wantBody, wantRange string) {
	t.Helper()
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": header})
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("Range=%q status=%d body=%s", header, rec.Code, rec.Body.String())
	}
	if rec.Body.String() != wantBody {
		t.Fatalf("Range=%q body=%q want %q", header, rec.Body.String(), wantBody)
	}
	if got := rec.Header().Get("Content-Range"); got != wantRange {
		t.Fatalf("Range=%q Content-Range=%q want %q", header, got, wantRange)
	}
	if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBody)) {
		t.Fatalf("Range=%q Content-Length=%q want %d", header, got, len(wantBody))
	}
	if rec.Header().Get("Accept-Ranges") != "bytes" {
		t.Fatalf("Accept-Ranges missing")
	}
}

func TestHandlerStreamRangeFirstBytes(t *testing.T) {
	runRangeCase(t, "bytes=0-4", "hello", "bytes 0-4/11")
}

func TestHandlerStreamRangeMiddleBytes(t *testing.T) {
	runRangeCase(t, "bytes=2-7", "llo wo", "bytes 2-7/11")
}

func TestHandlerStreamRangeOpenEnded(t *testing.T) {
	runRangeCase(t, "bytes=6-", "world", "bytes 6-10/11")
}

func TestHandlerStreamRangeClampedEnd(t *testing.T) {
	runRangeCase(t, "bytes=6-99", "world", "bytes 6-10/11")
}

func TestHandlerStreamRangeSuffix(t *testing.T) {
	runRangeCase(t, "bytes=-5", "world", "bytes 6-10/11")
}

func TestHandlerStreamRangeSuffixLongerThanFile(t *testing.T) {
	runRangeCase(t, "bytes=-99", "hello world", "bytes 0-10/11")
}

func TestHandlerStreamRangeOutOfBounds(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=11-"})
	if rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Range"); got != "bytes */11" {
		t.Fatalf("Content-Range=%q", got)
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 41600 || env.Details["reason"] != "range_not_satisfiable" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerStreamRangeInvalidCases(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	for _, header := range []string{"bytes=abc", "bytes=5-2", "bytes=-0", "items=0-1", "bytes="} {
		rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": header})
		if rec.Code != http.StatusRequestedRangeNotSatisfiable {
			t.Fatalf("Range=%q status=%d want 416", header, rec.Code)
		}
		if rec.Header().Get("Content-Range") != "bytes */11" {
			t.Fatalf("Range=%q Content-Range=%q", header, rec.Header().Get("Content-Range"))
		}
	}
}

func TestHandlerStreamMultiRangeIgnored(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=0-1,4-5"})
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200", rec.Code)
	}
	if rec.Body.String() != "hello world" {
		t.Fatalf("body=%q", rec.Body.String())
	}
	if got := rec.Header().Get("X-Preview-Range-Ignored"); got != "multiple" {
		t.Fatalf("X-Preview-Range-Ignored=%q", got)
	}
}

func TestHandlerStreamIfNoneMatch304(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	etag := FileETag(int64(len("hello world")), mTimeMs(file))
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"If-None-Match": etag})
	if rec.Code != http.StatusNotModified {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("304 body should be empty, got %d bytes", rec.Body.Len())
	}
	if got := rec.Header().Get("ETag"); got != etag {
		t.Fatalf("ETag=%q want %q", got, etag)
	}
}

func TestHandlerStreamIfNoneMatchWeakAndStar404(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	etag := FileETag(int64(len("hello world")), mTimeMs(file))
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"If-None-Match": "W/" + etag})
	if rec.Code != http.StatusNotModified {
		t.Fatalf("weak etag status=%d", rec.Code)
	}
	rec = f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"If-None-Match": "*"})
	if rec.Code != http.StatusNotModified {
		t.Fatalf("star etag status=%d", rec.Code)
	}
}

func TestHandlerStreamIfNoneMatchMismatch200(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"If-None-Match": `"something-else"`})
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200", rec.Code)
	}
	if rec.Body.String() != "hello world" {
		t.Fatalf("body=%q", rec.Body.String())
	}
}

func TestHandlerStreamModifiedFileOldETagReturns200(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello world"))
	ticket := f.ticketFor(file)
	oldETag := FileETag(int64(len("hello world")), mTimeMs(file))
	writeTestFile(t, file, []byte("hello world v2!"))
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"If-None-Match": oldETag})
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200 after file modification", rec.Code)
	}
	if rec.Body.String() != "hello world v2!" {
		t.Fatalf("body=%q", rec.Body.String())
	}
	if rec.Header().Get("X-File-Modified") != "true" {
		t.Fatalf("X-File-Modified=%q", rec.Header().Get("X-File-Modified"))
	}
	newETag := rec.Header().Get("ETag")
	if newETag == oldETag {
		t.Fatalf("ETag should change after file modification")
	}
	if newETag != FileETag(int64(len("hello world v2!")), mTimeMs(file)) {
		t.Fatalf("new ETag=%q", newETag)
	}
}

func TestHandlerStreamTicketExpired401(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello"))
	ticket := f.ticketFor(file)
	f.clock.Advance(5*time.Minute + time.Millisecond)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40101 || env.Msg != "ticket expired" || env.Details["reason"] != "ticket_expired" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerStreamTicketValidBeforeExpiry(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello"))
	ticket := f.ticketFor(file)
	f.clock.Advance(4 * time.Minute)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200 before expiry", rec.Code)
	}
}

func TestHandlerStreamTicketTampered401(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello"))
	ticket := f.ticketFor(file)
	payloadB64, sigB64, ok := strings.Cut(ticket, ".")
	if !ok {
		t.Fatalf("bad ticket format")
	}
	payload, _ := base64.RawURLEncoding.DecodeString(payloadB64)
	payload[0] = 'X'
	tampered := base64.RawURLEncoding.EncodeToString(payload) + "." + sigB64
	rec := f.getStream("/api/v1/preview/file?ticket="+tampered, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40101 || env.Details["reason"] != "ticket_invalid" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerStreamTicketMissing401(t *testing.T) {
	f := newHandlerFixture(t, nil)
	rec := f.getStream("/api/v1/preview/file", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40101 || env.Details["reason"] != "ticket_invalid" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerStreamPermissionRevokedAfterIssue403(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello"))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("initial stream status=%d", rec.Code)
	}
	f.resolver.set("u1") // revoke all roots for user
	rec = f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("revoked stream status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 42007 || env.Details["reason"] != "NO_ALLOWED_ROOTS" {
		t.Fatalf("envelope=%+v", env)
	}
	if strings.Contains(rec.Body.String(), f.root) {
		t.Fatalf("revoked error leaked root path")
	}
	// Restoring the ACL makes the same still-valid ticket usable again.
	f.resolver.set("u1", f.root)
	rec = f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK || rec.Body.String() != "hello" {
		t.Fatalf("restored stream status=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestHandlerStreamTicketBoundToOnePath(t *testing.T) {
	f := newHandlerFixture(t, nil)
	fileA := f.writeFile("a.txt", []byte("AAA"))
	fileB := f.writeFile("b.txt", []byte("BBB"))
	ticketA := f.ticketFor(fileA)
	ticketB := f.ticketFor(fileB)
	if ticketA == ticketB {
		t.Fatalf("tickets for different files must differ")
	}
	rec := f.getStream("/api/v1/preview/file?ticket="+ticketA, nil)
	if rec.Body.String() != "AAA" {
		t.Fatalf("ticket A body=%q", rec.Body.String())
	}
	// Extra path query parameters must not redirect a ticket to another file.
	rec = f.getStream("/api/v1/preview/file?ticket="+ticketA+"&path="+fileB, nil)
	if rec.Code != http.StatusOK || rec.Body.String() != "AAA" {
		t.Fatalf("ticket A with path override status=%d body=%q", rec.Code, rec.Body.String())
	}
	rec = f.getStream("/api/v1/preview/file?ticket="+ticketB, nil)
	if rec.Body.String() != "BBB" {
		t.Fatalf("ticket B body=%q", rec.Body.String())
	}
	claimsA, terr := f.svc.TicketSigner().Verify(ticketA, f.clock.Now())
	if terr != nil || claimsA.RealPath != fileA {
		t.Fatalf("ticket A claims=%+v err=%v", claimsA, terr)
	}
}

func TestHandlerStreamChunkLimit200AndContinueWithRange(t *testing.T) {
	f := newHandlerFixture(t, func(cfg *Config) {
		cfg.ChunkMaxBytes = 8
	})
	const content = "0123456789abcdefghij"
	file := f.writeFile("big.txt", []byte(content))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if rec.Body.String() != content[:8] {
		t.Fatalf("first chunk=%q", rec.Body.String())
	}
	if rec.Header().Get("Content-Length") != "8" {
		t.Fatalf("Content-Length=%q", rec.Header().Get("Content-Length"))
	}
	if rec.Header().Get("X-Preview-Chunk-Limit") != "8" {
		t.Fatalf("X-Preview-Chunk-Limit=%q", rec.Header().Get("X-Preview-Chunk-Limit"))
	}
	if rec.Header().Get("X-Preview-Truncated") != "true" {
		t.Fatalf("X-Preview-Truncated=%q", rec.Header().Get("X-Preview-Truncated"))
	}
	rec2 := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=8-15"})
	if rec2.Code != http.StatusPartialContent || rec2.Body.String() != content[8:16] {
		t.Fatalf("second chunk status=%d body=%q", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get("Content-Range") != "bytes 8-15/20" {
		t.Fatalf("Content-Range=%q", rec2.Header().Get("Content-Range"))
	}
	rec3 := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=16-"})
	if rec3.Code != http.StatusPartialContent || rec3.Body.String() != content[16:] {
		t.Fatalf("third chunk status=%d body=%q", rec3.Code, rec3.Body.String())
	}
	reassembled := rec.Body.String() + rec2.Body.String() + rec3.Body.String()
	if reassembled != content {
		t.Fatalf("reassembled=%q want %q", reassembled, content)
	}
}

func TestHandlerStreamRangeClampedToChunkMax(t *testing.T) {
	f := newHandlerFixture(t, func(cfg *Config) {
		cfg.ChunkMaxBytes = 8
	})
	const content = "0123456789abcdefghij"
	file := f.writeFile("big.txt", []byte(content))
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=0-19"})
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status=%d", rec.Code)
	}
	if rec.Body.String() != content[:8] {
		t.Fatalf("body=%q", rec.Body.String())
	}
	if rec.Header().Get("Content-Range") != "bytes 0-7/20" {
		t.Fatalf("Content-Range=%q", rec.Header().Get("Content-Range"))
	}
	if rec.Header().Get("Content-Length") != "8" {
		t.Fatalf("Content-Length=%q", rec.Header().Get("Content-Length"))
	}
	if rec.Header().Get("X-Preview-Chunk-Limit") != "8" || rec.Header().Get("X-Preview-Truncated") != "true" {
		t.Fatalf("chunk headers missing")
	}
}

func TestHandlerStreamLargeTextCappedByMaxTextFileBytes(t *testing.T) {
	f := newHandlerFixture(t, func(cfg *Config) {
		cfg.MaxTextFileBytes = 1024
	})
	content := strings.Repeat("a", 3000)
	file := f.writeFile("big.txt", []byte(content))
	m := f.manifestFor(file)
	if m.Limits == nil || !*m.Limits.TruncatedByCap {
		t.Fatalf("manifest should mark truncated_by_cap")
	}
	if m.Artifacts.Text == nil || m.Artifacts.Text.ChunkSize == nil || int64(*m.Artifacts.Text.ChunkSize) != 4<<20 {
		t.Fatalf("text chunk_size=%+v", m.Artifacts.Text)
	}
	ticket := ticketFromURL(t, *m.Artifacts.Text.Url)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if rec.Body.Len() != 1024 {
		t.Fatalf("default text response len=%d want 1024", rec.Body.Len())
	}
	if rec.Header().Get("X-Preview-Truncated") != "true" || rec.Header().Get("X-Preview-Chunk-Limit") != "1024" {
		t.Fatalf("chunk headers missing: %v", rec.Header())
	}
	rec2 := f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=1024-2999"})
	if rec2.Code != http.StatusPartialContent || rec2.Body.Len() != 1976 {
		t.Fatalf("second range status=%d len=%d", rec2.Code, rec2.Body.Len())
	}
}

func TestHandlerStreamEmptyFile(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("empty.txt", nil)
	ticket := f.ticketFor(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("empty file status=%d len=%d", rec.Code, rec.Body.Len())
	}
	if rec.Header().Get("Content-Length") != "0" {
		t.Fatalf("Content-Length=%q", rec.Header().Get("Content-Length"))
	}
	rec = f.getStream("/api/v1/preview/file?ticket="+ticket, map[string]string{"Range": "bytes=0-"})
	if rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("empty file range status=%d", rec.Code)
	}
	if rec.Header().Get("Content-Range") != "bytes */0" {
		t.Fatalf("Content-Range=%q", rec.Header().Get("Content-Range"))
	}
}

func TestHandlerStreamFileRemovedAfterIssue404(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello"))
	ticket := f.ticketFor(file)
	if err := os.Remove(file); err != nil {
		t.Fatalf("remove: %v", err)
	}
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	env := decodeEnvelope(t, rec)
	if env.Code != 40401 || env.Details["reason"] != "file_not_found" {
		t.Fatalf("envelope=%+v", env)
	}
}

func TestHandlerStreamFileNotFoundNoLeak(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("notes.txt", []byte("hello"))
	ticket := f.ticketFor(file)
	os.Remove(file)
	rec := f.getStream("/api/v1/preview/file?ticket="+ticket, nil)
	if strings.Contains(rec.Body.String(), f.root) || strings.Contains(rec.Body.String(), file) {
		t.Fatalf("404 leaked path: %s", rec.Body.String())
	}
}

func TestHandlerStreamOfficeCADDownloadStillStreams(t *testing.T) {
	f := newHandlerFixture(t, nil)
	file := f.writeFile("report.docx", []byte("PK\x03\x04fake-docx"))
	m := f.manifestFor(file)
	if m.Supported || m.Artifacts.Download == nil {
		t.Fatalf("reserved manifest wrong: supported=%v artifacts=%+v", m.Supported, m.Artifacts)
	}
	rec := f.getStream(*m.Artifacts.Download.Url, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("download stream status=%d", rec.Code)
	}
	if rec.Header().Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("Content-Type=%q", rec.Header().Get("Content-Type"))
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff")
	}
	if rec.Body.String() != "PK\x03\x04fake-docx" {
		t.Fatalf("body mismatch")
	}
}
