package preview

import (
	"bytes"
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

type serviceFixture struct {
	t        *testing.T
	tmp      string
	root     string
	resolver *staticResolver
	clock    *testClock
	svc      *Service
}

func newServiceFixture(t *testing.T, mutate func(*Config)) *serviceFixture {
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
	return &serviceFixture{t: t, tmp: tmp, root: root, resolver: resolver, clock: clock, svc: svc}
}

func (f *serviceFixture) manifestRequest(path string) gen.PreviewManifestRequest {
	return gen.PreviewManifestRequest{
		Target: gen.PreviewTarget{
			Kind: gen.Source,
			Source: gen.PreviewSource{
				Kind: gen.SessionPath,
				Path: &path,
			},
		},
	}
}

func (f *serviceFixture) manifest(path string) *gen.PreviewManifest {
	f.t.Helper()
	m, err := f.svc.Manifest(context.Background(), "u1", f.manifestRequest(path))
	if err != nil {
		f.t.Fatalf("Manifest(%s): %v", path, err)
	}
	return m
}

func ticketFromURL(t *testing.T, rawURL string) string {
	t.Helper()
	if !strings.HasPrefix(rawURL, "/api/v1/preview/file?ticket=") {
		t.Fatalf("unexpected artifact URL %q", rawURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	ticket := u.Query().Get("ticket")
	if ticket == "" {
		t.Fatalf("missing ticket in %q", rawURL)
	}
	return ticket
}

func TestNewServiceValidationAndDefaults(t *testing.T) {
	if _, err := NewService(Config{}); err == nil {
		t.Fatalf("missing secret key must fail")
	}
	svc, err := NewService(Config{SecretKey: testSignerKey()})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if svc.cfg.TicketTTL != 5*time.Minute {
		t.Fatalf("TTL=%v", svc.cfg.TicketTTL)
	}
	if svc.cfg.MaxTextFileBytes != 2<<20 {
		t.Fatalf("MaxTextFileBytes=%d", svc.cfg.MaxTextFileBytes)
	}
	if svc.cfg.MaxLineChars != 10000 {
		t.Fatalf("MaxLineChars=%d", svc.cfg.MaxLineChars)
	}
	if svc.cfg.MaxImageBytes != 50<<20 {
		t.Fatalf("MaxImageBytes=%d", svc.cfg.MaxImageBytes)
	}
	if svc.cfg.ChunkMaxBytes != 4<<20 {
		t.Fatalf("ChunkMaxBytes=%d", svc.cfg.ChunkMaxBytes)
	}
}

func TestServiceManifestMarkdown(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "docs", "README.md")
	content := []byte("# Hello\n\n![arch](./img/arch.png)\n")
	writeTestFile(t, file, content)
	m := f.manifest(file)
	if m.Kind != gen.Markdown || m.Renderer != "builtin" || !m.Supported {
		t.Fatalf("kind=%s renderer=%s supported=%v", m.Kind, m.Renderer, m.Supported)
	}
	if m.Mime == nil || *m.Mime != "text/markdown; charset=utf-8" {
		t.Fatalf("mime=%v", m.Mime)
	}
	if m.Size == nil || *m.Size != int64(len(content)) {
		t.Fatalf("size=%v", m.Size)
	}
	if m.Etag == nil || *m.Etag != FileETag(int64(len(content)), mTimeMs(file)) {
		t.Fatalf("etag=%v", m.Etag)
	}
	if m.ModifiedAt == nil || *m.ModifiedAt == "" {
		t.Fatalf("modified_at missing")
	}
	if m.Encoding == nil || *m.Encoding != gen.Utf8 {
		t.Fatalf("encoding=%v", m.Encoding)
	}
	if m.IsBinary == nil || *m.IsBinary {
		t.Fatalf("is_binary=%v", m.IsBinary)
	}
	if m.LanguageId == nil || *m.LanguageId != "markdown" {
		t.Fatalf("language_id=%v", m.LanguageId)
	}
	if m.Modes == nil || strings.Join(*m.Modes, ",") != "rendered,source" {
		t.Fatalf("modes=%v", m.Modes)
	}
	if m.ExpiresAtMs == nil || *m.ExpiresAtMs != f.clock.Now().Add(5*time.Minute).UnixMilli() {
		t.Fatalf("expires_at_ms=%v", m.ExpiresAtMs)
	}
	if m.Limits == nil || m.Limits.MaxLineChars == nil || *m.Limits.MaxLineChars != 10000 {
		t.Fatalf("limits=%+v", m.Limits)
	}
	if *m.Limits.TruncatedByCap {
		t.Fatalf("small file should not be truncated")
	}
	if *m.Limits.LoadedBytesCap != int64(len(content)) || *m.Limits.TotalBytes != int64(len(content)) {
		t.Fatalf("limits cap/total wrong: %+v", m.Limits)
	}
	if m.Limits.HighlightEnabled == nil || !*m.Limits.HighlightEnabled {
		t.Fatalf("highlight should be enabled for small file")
	}
	if m.Artifacts.Text == nil || m.Artifacts.Text.Url == nil {
		t.Fatalf("text artifact missing")
	}
	ticket := ticketFromURL(t, *m.Artifacts.Text.Url)
	if m.Artifacts.Text.ChunkSize == nil || int64(*m.Artifacts.Text.ChunkSize) != 4<<20 {
		t.Fatalf("chunk_size=%v", m.Artifacts.Text.ChunkSize)
	}
	if m.Artifacts.Text.TotalBytes == nil || *m.Artifacts.Text.TotalBytes != int64(len(content)) {
		t.Fatalf("text total_bytes=%v", m.Artifacts.Text.TotalBytes)
	}
	if m.Artifacts.Download == nil || m.Artifacts.Download.Url == nil {
		t.Fatalf("download artifact missing")
	}
	if *m.Artifacts.Download.Url != *m.Artifacts.Text.Url {
		t.Fatalf("download and text should use same ticketed stream URL")
	}
	if m.Artifacts.AdditionalProperties["base_dir"] != filepath.Dir(file) {
		t.Fatalf("base_dir=%v want %s", m.Artifacts.AdditionalProperties["base_dir"], filepath.Dir(file))
	}
	if m.Artifacts.AdditionalProperties["markdown_variant"] != "md" {
		t.Fatalf("markdown_variant=%v", m.Artifacts.AdditionalProperties["markdown_variant"])
	}
	if m.Artifacts.AdditionalProperties["truncated"] != false {
		t.Fatalf("truncated extra=%v", m.Artifacts.AdditionalProperties["truncated"])
	}
	claims, terr := f.svc.TicketSigner().Verify(ticket, f.clock.Now())
	if terr != nil {
		t.Fatalf("verify ticket: %v", terr)
	}
	realFile, _ := filepath.EvalSymlinks(file)
	if claims.RealPath != realFile || claims.Size != int64(len(content)) || claims.UserID != "u1" || claims.Scope != "preview_read" {
		t.Fatalf("claims=%+v", claims)
	}
}

func mTimeMs(path string) int64 {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.ModTime().UnixMilli()
}

func TestServiceManifestMDX(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "doc.mdx")
	writeTestFile(t, file, []byte("# Doc\n<Widget />\n"))
	m := f.manifest(file)
	if m.Kind != gen.Markdown {
		t.Fatalf("kind=%s", m.Kind)
	}
	if m.Artifacts.AdditionalProperties["markdown_variant"] != "mdx" {
		t.Fatalf("variant=%v", m.Artifacts.AdditionalProperties["markdown_variant"])
	}
	warnings, _ := m.Artifacts.AdditionalProperties["warnings"].([]string)
	found := false
	for _, w := range warnings {
		if w == "mdx_jsx_not_executed" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected mdx warning, got %v", m.Artifacts.AdditionalProperties["warnings"])
	}
	if m.LanguageId == nil || *m.LanguageId != "mdx" {
		t.Fatalf("language_id=%v", m.LanguageId)
	}
}

func TestServiceManifestImage(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "pic.png")
	data := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a}
	writeTestFile(t, file, data)
	m := f.manifest(file)
	if m.Kind != gen.Image || !m.Supported {
		t.Fatalf("kind=%s supported=%v", m.Kind, m.Supported)
	}
	if m.Mime == nil || *m.Mime != "image/png" {
		t.Fatalf("mime=%v", m.Mime)
	}
	if m.IsBinary == nil || !*m.IsBinary {
		t.Fatalf("image should be binary")
	}
	if m.Modes == nil || len(*m.Modes) != 1 || (*m.Modes)[0] != "image" {
		t.Fatalf("modes=%v", m.Modes)
	}
	if m.Artifacts.ImageOriginal == nil || m.Artifacts.ImageOriginal.Url == nil {
		t.Fatalf("image_original missing")
	}
	ticketFromURL(t, *m.Artifacts.ImageOriginal.Url)
	if *m.Artifacts.ImageOriginal.Mime != "image/png" {
		t.Fatalf("artifact mime=%s", *m.Artifacts.ImageOriginal.Mime)
	}
	if m.Artifacts.ImageOriginal.Size == nil || *m.Artifacts.ImageOriginal.Size != int64(len(data)) {
		t.Fatalf("artifact size=%v", m.Artifacts.ImageOriginal.Size)
	}
	if m.Artifacts.Download == nil {
		t.Fatalf("download artifact missing")
	}
	if _, ok := m.Artifacts.AdditionalProperties["is_svg"]; ok {
		t.Fatalf("png should not carry is_svg")
	}
}

func TestServiceManifestSVG(t *testing.T) {
	f := newServiceFixture(t, nil)
	clean := filepath.Join(f.root, "icon.svg")
	writeTestFile(t, clean, []byte(`<svg xmlns="http://www.w3.org/2000/svg"><circle r="1"/></svg>`))
	m := f.manifest(clean)
	if m.Kind != gen.Image {
		t.Fatalf("kind=%s", m.Kind)
	}
	if m.Mime == nil || *m.Mime != "image/svg+xml" {
		t.Fatalf("mime=%v", m.Mime)
	}
	if m.Artifacts.AdditionalProperties["is_svg"] != true {
		t.Fatalf("is_svg=%v", m.Artifacts.AdditionalProperties["is_svg"])
	}
	if _, ok := m.Artifacts.AdditionalProperties["warnings"]; ok {
		t.Fatalf("clean svg should have no warnings")
	}

	evil := filepath.Join(f.root, "evil.svg")
	writeTestFile(t, evil, []byte(`<svg><script>alert(1)</script></svg>`))
	em := f.manifest(evil)
	warnings, _ := em.Artifacts.AdditionalProperties["warnings"].([]string)
	if len(warnings) == 0 || warnings[0] != "svg_contains_script" {
		t.Fatalf("warnings=%v", em.Artifacts.AdditionalProperties["warnings"])
	}
}

func TestServiceManifestSource(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "main.go")
	content := []byte("package main\n\nfunc main() {}\n")
	writeTestFile(t, file, content)
	m := f.manifest(file)
	if m.Kind != gen.Source || !m.Supported {
		t.Fatalf("kind=%s supported=%v", m.Kind, m.Supported)
	}
	if m.LanguageId == nil || *m.LanguageId != "go" {
		t.Fatalf("language_id=%v", m.LanguageId)
	}
	if m.Encoding == nil || *m.Encoding != gen.Utf8 {
		t.Fatalf("encoding=%v", m.Encoding)
	}
	if m.Modes == nil || (*m.Modes)[0] != "source" {
		t.Fatalf("modes=%v", m.Modes)
	}
	if m.Artifacts.Text == nil || m.Artifacts.Text.Url == nil {
		t.Fatalf("text artifact missing")
	}
	if m.Limits == nil || m.Limits.MaxLineChars == nil || *m.Limits.MaxLineChars != 10000 {
		t.Fatalf("limits=%+v", m.Limits)
	}
	if m.Artifacts.AdditionalProperties["truncated"] != false {
		t.Fatalf("truncated=%v", m.Artifacts.AdditionalProperties["truncated"])
	}
}

func TestServiceManifestLargeTextTruncated(t *testing.T) {
	f := newServiceFixture(t, func(cfg *Config) {
		cfg.MaxTextFileBytes = 1024
	})
	file := filepath.Join(f.root, "big.txt")
	writeTestFile(t, file, bytes.Repeat([]byte("a"), 3000))
	m := f.manifest(file)
	if m.Limits == nil {
		t.Fatalf("limits missing")
	}
	if m.Limits.TruncatedByCap == nil || !*m.Limits.TruncatedByCap {
		t.Fatalf("truncated_by_cap should be true")
	}
	if *m.Limits.LoadedBytesCap != 1024 || *m.Limits.TotalBytes != 3000 {
		t.Fatalf("loaded=%d total=%d", *m.Limits.LoadedBytesCap, *m.Limits.TotalBytes)
	}
	if m.Artifacts.AdditionalProperties["truncated"] != true {
		t.Fatalf("artifacts truncated=%v", m.Artifacts.AdditionalProperties["truncated"])
	}
	if m.Limits.HighlightEnabled == nil || !*m.Limits.HighlightEnabled {
		t.Fatalf("small total bytes should keep highlight enabled")
	}
}

func TestServiceManifestHighlightDisabledForLargeSource(t *testing.T) {
	f := newServiceFixture(t, func(cfg *Config) {
		cfg.MaxTextFileBytes = 1 << 20
	})
	file := filepath.Join(f.root, "large.js")
	writeTestFile(t, file, bytes.Repeat([]byte("x"), int(HighlightMaxBytes)+10))
	m := f.manifest(file)
	if m.Limits.HighlightEnabled == nil || *m.Limits.HighlightEnabled {
		t.Fatalf("highlight should be disabled above 256KiB")
	}
}

func TestServiceManifestMaxLineCharsOverride(t *testing.T) {
	f := newServiceFixture(t, func(cfg *Config) {
		cfg.MaxLineChars = 4321
	})
	file := filepath.Join(f.root, "long.txt")
	writeTestFile(t, file, []byte(strings.Repeat("z", 20000)))
	m := f.manifest(file)
	if m.Limits.MaxLineChars == nil || *m.Limits.MaxLineChars != 4321 {
		t.Fatalf("max_line_chars=%v", m.Limits.MaxLineChars)
	}
}

func TestServiceManifestImageTooLarge(t *testing.T) {
	f := newServiceFixture(t, func(cfg *Config) {
		cfg.MaxImageBytes = 64
	})
	file := filepath.Join(f.root, "huge.png")
	writeTestFile(t, file, append([]byte{0x89, 'P', 'N', 'G'}, bytes.Repeat([]byte{1}, 200)...))
	_, err := f.svc.Manifest(context.Background(), "u1", f.manifestRequest(file))
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err=%v want ErrTooLarge", err)
	}
}

func TestServiceManifestOfficeCADReserved(t *testing.T) {
	f := newServiceFixture(t, nil)
	cases := []struct {
		name string
		kind gen.PreviewKind
	}{
		{"report.docx", gen.OfficeDoc},
		{"sheet.xlsx", gen.OfficeSheet},
		{"slides.pptx", gen.OfficeSlide},
		{"drawing.dwg", gen.CadDrawing},
		{"drawing.dxf", gen.CadDrawing},
		{"manual.pdf", gen.Pdf},
	}
	for _, tc := range cases {
		file := filepath.Join(f.root, tc.name)
		writeTestFile(t, file, []byte("PK\x03\x04fake"))
		m := f.manifest(file)
		if m.Kind != tc.kind {
			t.Fatalf("%s: kind=%s want %s", tc.name, m.Kind, tc.kind)
		}
		if m.Supported {
			t.Fatalf("%s: reserved type must not be supported", tc.name)
		}
		if m.Unsupported == nil || m.Unsupported.Code == nil || *m.Unsupported.Code != "UNSUPPORTED_TYPE" {
			t.Fatalf("%s: unsupported=%+v", tc.name, m.Unsupported)
		}
		if m.Unsupported.SuggestedAction == nil || *m.Unsupported.SuggestedAction != gen.Download {
			t.Fatalf("%s: suggested_action=%v", tc.name, m.Unsupported.SuggestedAction)
		}
		if m.Conversion == nil || m.Conversion.State != gen.PreviewConversionStateFailed {
			t.Fatalf("%s: conversion=%+v", tc.name, m.Conversion)
		}
		if m.Conversion.Error == nil || m.Conversion.Error.Code == nil || *m.Conversion.Error.Code != "NOT_IMPLEMENTED" {
			t.Fatalf("%s: conversion error=%+v", tc.name, m.Conversion.Error)
		}
		if m.Artifacts.Download == nil || m.Artifacts.Download.Url == nil {
			t.Fatalf("%s: download artifact missing", tc.name)
		}
		ticketFromURL(t, *m.Artifacts.Download.Url)
		if tc.kind == gen.CadDrawing {
			if m.Artifacts.Layers == nil || len(*m.Artifacts.Layers) != 0 {
				t.Fatalf("%s: layers reserved structure missing: %+v", tc.name, m.Artifacts.Layers)
			}
			if m.Artifacts.Pages != nil {
				t.Fatalf("%s: cad should not set pages", tc.name)
			}
		} else {
			if m.Artifacts.Pages == nil || m.Artifacts.Pages.Count == nil || *m.Artifacts.Pages.Count != 0 {
				t.Fatalf("%s: pages reserved structure missing: %+v", tc.name, m.Artifacts.Pages)
			}
			if m.Artifacts.Pages.Items == nil || len(*m.Artifacts.Pages.Items) != 0 {
				t.Fatalf("%s: pages.items missing", tc.name)
			}
		}
	}
}

func TestServiceManifestBinaryUnsupported(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "data.txt")
	writeTestFile(t, file, []byte("abc\x00def"))
	m := f.manifest(file)
	if m.Supported {
		t.Fatalf("binary file must be unsupported")
	}
	if m.Kind != gen.Source {
		t.Fatalf("kind=%s", m.Kind)
	}
	if m.IsBinary == nil || !*m.IsBinary {
		t.Fatalf("is_binary should be true")
	}
	if m.Unsupported == nil || m.Unsupported.Code == nil || *m.Unsupported.Code != "BINARY_UNSUPPORTED" {
		t.Fatalf("unsupported=%+v", m.Unsupported)
	}
	if m.Artifacts.Text != nil {
		t.Fatalf("binary should not expose text artifact")
	}
	if m.Artifacts.Download == nil {
		t.Fatalf("binary should expose download artifact")
	}
}

func TestServiceManifestDirectoryRejected(t *testing.T) {
	f := newServiceFixture(t, nil)
	dir := filepath.Join(f.root, "folder")
	mustMkdir(t, dir)
	_, err := f.svc.Manifest(context.Background(), "u1", f.manifestRequest(dir))
	if !errors.Is(err, ErrIsDirectory) {
		t.Fatalf("err=%v want ErrIsDirectory", err)
	}
}

func TestServiceManifestNotFound(t *testing.T) {
	f := newServiceFixture(t, nil)
	_, err := f.svc.Manifest(context.Background(), "u1", f.manifestRequest(filepath.Join(f.root, "nope.md")))
	if !errors.Is(err, ErrPathNotFound) {
		t.Fatalf("err=%v want ErrPathNotFound", err)
	}
}

func TestServiceManifestInvalidTarget(t *testing.T) {
	f := newServiceFixture(t, nil)
	_, err := f.svc.Manifest(context.Background(), "u1", gen.PreviewManifestRequest{
		Target: gen.PreviewTarget{Source: gen.PreviewSource{Kind: gen.SessionPath}},
	})
	if !errors.Is(err, ErrInvalidTarget) {
		t.Fatalf("err=%v want ErrInvalidTarget", err)
	}
	_, err = f.svc.Manifest(context.Background(), "u1", gen.PreviewManifestRequest{
		Target: gen.PreviewTarget{Source: gen.PreviewSource{Kind: gen.FileId}},
	})
	if !errors.Is(err, ErrUnsupportedSource) {
		t.Fatalf("err=%v want ErrUnsupportedSource", err)
	}
	_, err = f.svc.Manifest(context.Background(), "", f.manifestRequest("/x"))
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("err=%v want ErrUnauthorized", err)
	}
}

func TestServiceManifestExternalURL(t *testing.T) {
	f := newServiceFixture(t, nil)
	u := "https://example.com/page"
	m, err := f.svc.Manifest(context.Background(), "u1", gen.PreviewManifestRequest{
		Target: gen.PreviewTarget{
			Kind:   gen.Source,
			Source: gen.PreviewSource{Kind: gen.ExternalUrl, Url: &u},
		},
	})
	if err != nil {
		t.Fatalf("Manifest: %v", err)
	}
	if m.Supported {
		t.Fatalf("external URL must not be supported inline")
	}
	if m.Unsupported == nil || *m.Unsupported.Code != "EXTERNAL_URL" || *m.Unsupported.SuggestedAction != gen.OpenExternal {
		t.Fatalf("unsupported=%+v", m.Unsupported)
	}
}

func TestServiceManifestTicketForFilter(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "a.md")
	writeTestFile(t, file, []byte("# a"))
	onlyText := []string{"text"}
	req := f.manifestRequest(file)
	req.TicketFor = &onlyText
	m, err := f.svc.Manifest(context.Background(), "u1", req)
	if err != nil {
		t.Fatalf("Manifest: %v", err)
	}
	if m.Artifacts.Text == nil {
		t.Fatalf("text artifact should be issued")
	}
	if m.Artifacts.Download != nil {
		t.Fatalf("download artifact should be omitted when not requested")
	}
	onlyDownload := []string{"download"}
	req.TicketFor = &onlyDownload
	m, err = f.svc.Manifest(context.Background(), "u1", req)
	if err != nil {
		t.Fatalf("Manifest: %v", err)
	}
	if m.Artifacts.Text != nil || m.Artifacts.Download == nil {
		t.Fatalf("ticket_for filter not applied: text=%v download=%v", m.Artifacts.Text, m.Artifacts.Download)
	}
}

func TestServiceManifestChineseFilename(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "资料", "需求说明.md")
	writeTestFile(t, file, []byte("# 需求\n"))
	m := f.manifest(file)
	if m.Kind != gen.Markdown {
		t.Fatalf("kind=%s", m.Kind)
	}
	if m.Artifacts.AdditionalProperties["base_dir"] != filepath.Dir(file) {
		t.Fatalf("base_dir=%v", m.Artifacts.AdditionalProperties["base_dir"])
	}
}

func TestServiceResolveMarkdownAssets(t *testing.T) {
	f := newServiceFixture(t, nil)
	docs := filepath.Join(f.root, "docs")
	writeTestFile(t, filepath.Join(docs, "img", "arch.png"), []byte{0x89, 'P', 'N', 'G'})
	writeTestFile(t, filepath.Join(docs, "img", "中文图.png"), []byte{0x89, 'P', 'N', 'G', 1})
	outside := filepath.Join(f.tmp, "outside.png")
	writeTestFile(t, outside, []byte{0x89, 'P', 'N', 'G'})
	content := []byte(strings.Join([]string{
		"# Doc",
		"![arch](./img/arch.png)",
		"![remote](https://example.com/x.png)",
		"![escape](../../outside.png)",
		"![cn](img/%E4%B8%AD%E6%96%87%E5%9B%BE.png)",
		"![data](data:image/png;base64,AAAA)",
		"![missing](./img/none.png)",
	}, "\n"))
	mdPath := filepath.Join(docs, "guide.md")
	assets, err := f.svc.ResolveMarkdownAssets(context.Background(), "u1", mdPath, content)
	if err != nil {
		t.Fatalf("ResolveMarkdownAssets: %v", err)
	}
	if len(assets) != 2 {
		t.Fatalf("assets=%d want 2: %+v", len(assets), assets)
	}
	if assets[0].Link != "./img/arch.png" || assets[0].MIME != "image/png" {
		t.Fatalf("asset[0]=%+v", assets[0])
	}
	if assets[0].RealPath != filepath.Join(docs, "img", "arch.png") {
		t.Fatalf("asset[0].RealPath=%q", assets[0].RealPath)
	}
	ticketFromURL(t, assets[0].URL)
	if assets[0].Kind != gen.Image {
		t.Fatalf("kind=%s", assets[0].Kind)
	}
	if assets[1].Link != "img/中文图.png" || assets[1].RealPath != filepath.Join(docs, "img", "中文图.png") {
		t.Fatalf("asset[1]=%+v", assets[1])
	}
}

func TestServiceResolveMarkdownAssetsRevoked(t *testing.T) {
	f := newServiceFixture(t, nil)
	docs := filepath.Join(f.root, "docs")
	writeTestFile(t, filepath.Join(docs, "a.png"), []byte{0x89, 'P', 'N', 'G'})
	content := []byte("![a](./a.png)")
	assets, err := f.svc.ResolveMarkdownAssets(context.Background(), "u1", filepath.Join(docs, "g.md"), content)
	if err != nil || len(assets) != 1 {
		t.Fatalf("initial assets=%d err=%v", len(assets), err)
	}
	f.resolver.set("u1")
	assets, err = f.svc.ResolveMarkdownAssets(context.Background(), "u1", filepath.Join(docs, "g.md"), content)
	if err != nil || len(assets) != 0 {
		t.Fatalf("revoked assets=%d err=%v", len(assets), err)
	}
}

func TestServiceManifestWorkspaceAbsPathSource(t *testing.T) {
	f := newServiceFixture(t, nil)
	file := filepath.Join(f.root, "ws.go")
	writeTestFile(t, file, []byte("package ws\n"))
	req := gen.PreviewManifestRequest{
		Target: gen.PreviewTarget{
			Kind: gen.Source,
			Source: gen.PreviewSource{
				Kind: gen.WorkspaceAbsPath,
				Path: &file,
			},
		},
	}
	m, err := f.svc.Manifest(context.Background(), "u1", req)
	if err != nil {
		t.Fatalf("Manifest: %v", err)
	}
	if m.Kind != gen.Source {
		t.Fatalf("kind=%s", m.Kind)
	}
}
