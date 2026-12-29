package preview

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

// Default thresholds (PLAN §7.6(E)).
const (
	DefaultMaxTextFileBytes int64 = 2 << 20 // 2 MiB
	DefaultMaxLineChars           = 10000
	DefaultMaxImageBytes    int64 = 50 << 20 // 50 MiB
	DefaultChunkMaxBytes    int64 = 4 << 20  // 4 MiB
	HighlightMaxBytes       int64 = 256 << 10
	sniffBytes                    = 8192
)

// Service-level sentinel errors mapped by the HTTP handler.
var (
	ErrTooLarge          = errors.New("preview: file too large")
	ErrInvalidTarget     = errors.New("preview: invalid preview target")
	ErrUnsupportedSource = errors.New("preview: unsupported preview source")
	ErrUnauthorized      = errors.New("preview: unauthorized")
)

// Config configures the preview Service. Zero numeric fields are replaced by
// the documented defaults.
type Config struct {
	SecretKey            []byte
	TicketTTL            time.Duration
	MaxTextFileBytes     int64
	MaxLineChars         int
	MaxImageBytes        int64
	ChunkMaxBytes        int64
	ProjectRootsResolver ProjectRootsResolver
	AllowedParentRoots   []string
	Logger               *slog.Logger
	// Now is an optional clock seam for tests; defaults to time.Now.
	Now func() time.Time
}

// Service builds PreviewManifests, signs tickets and supports the file stream
// handler.
type Service struct {
	cfg    Config
	policy *Policy
	signer *TicketSigner
	now    func() time.Time
	logger *slog.Logger
}

// NewService validates cfg and applies defaults.
func NewService(cfg Config) (*Service, error) {
	if len(cfg.SecretKey) == 0 {
		return nil, errors.New("preview: secret key is required")
	}
	if cfg.TicketTTL <= 0 {
		cfg.TicketTTL = DefaultTicketTTL
	}
	if cfg.MaxTextFileBytes <= 0 {
		cfg.MaxTextFileBytes = DefaultMaxTextFileBytes
	}
	if cfg.MaxLineChars <= 0 {
		cfg.MaxLineChars = DefaultMaxLineChars
	}
	if cfg.MaxImageBytes <= 0 {
		cfg.MaxImageBytes = DefaultMaxImageBytes
	}
	if cfg.ChunkMaxBytes <= 0 {
		cfg.ChunkMaxBytes = DefaultChunkMaxBytes
	}
	cfg.SecretKey = append([]byte(nil), cfg.SecretKey...)
	nowFunc := cfg.Now
	if nowFunc == nil {
		nowFunc = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Service{
		cfg:    cfg,
		policy: NewPolicy(cfg.AllowedParentRoots, cfg.ProjectRootsResolver),
		signer: NewTicketSignerWithTTL(cfg.SecretKey, cfg.TicketTTL),
		now:    nowFunc,
		logger: logger,
	}, nil
}

// Policy returns the path policy used by the service.
func (s *Service) Policy() *Policy { return s.policy }

// TicketSigner returns the signer (exposed for tests and handler use).
func (s *Service) TicketSigner() *TicketSigner { return s.signer }

// Now returns the service clock.
func (s *Service) Now() time.Time { return s.now() }

// FileETag builds the strong ETag from file size and mtime in ms.
func FileETag(size, mtimeMs int64) string {
	return `"` + formatHex(size) + "-" + formatHex(mtimeMs) + `"`
}

func formatHex(v int64) string {
	const digits = "0123456789abcdef"
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [16]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = digits[v&0xf]
		v >>= 4
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func previewFileURL(token string) string {
	return "/api/v1/preview/file?ticket=" + url.QueryEscape(token)
}

func ticketFilter(ticketFor *[]string) func(string) bool {
	if ticketFor == nil || len(*ticketFor) == 0 {
		return func(string) bool { return true }
	}
	set := make(map[string]bool, len(*ticketFor))
	for _, key := range *ticketFor {
		set[key] = true
	}
	return func(key string) bool { return set[key] }
}

// Manifest resolves the preview target, classifies the file and returns a
// contract PreviewManifest with ticket URLs on the requested artifacts.
func (s *Service) Manifest(ctx context.Context, userID string, req gen.PreviewManifestRequest) (*gen.PreviewManifest, error) {
	if strings.TrimSpace(userID) == "" {
		return nil, ErrUnauthorized
	}
	now := s.now()
	target := req.Target

	var rawPath string
	switch target.Source.Kind {
	case gen.SessionPath, gen.WorkspaceAbsPath:
		if target.Source.Path == nil || strings.TrimSpace(*target.Source.Path) == "" {
			return nil, fmt.Errorf("%w: source.path is required", ErrInvalidTarget)
		}
		rawPath = *target.Source.Path
	case gen.ExternalUrl:
		return s.externalURLManifest(target, now), nil
	default:
		return nil, fmt.Errorf("%w: source kind %q", ErrUnsupportedSource, target.Source.Kind)
	}

	realPath, err := s.policy.Resolve(ctx, userID, rawPath)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(realPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrPathNotFound
		}
		return nil, err
	}
	if st.IsDir() {
		return nil, ErrIsDirectory
	}
	if !st.Mode().IsRegular() {
		return nil, ErrNotRegularFile
	}
	prefix, err := firstNBytes(realPath, sniffBytes)
	if err != nil {
		return nil, err
	}
	info := ClassifyFileDetails(filepath.Base(realPath), realPath, prefix)
	if info.Class == ClassImage && st.Size() > s.cfg.MaxImageBytes {
		return nil, fmt.Errorf("%w: image exceeds max preview size", ErrTooLarge)
	}

	token, _, err := s.signer.Issue(realPath, st.Size(), st.ModTime().UnixMilli(), userID, now)
	if err != nil {
		return nil, err
	}
	allow := ticketFilter(req.TicketFor)
	return s.buildManifest(info, realPath, st, token, now, allow), nil
}

func (s *Service) externalURLManifest(target gen.PreviewTarget, now time.Time) *gen.PreviewManifest {
	kind := target.Kind
	if kind == "" {
		kind = gen.Source
	}
	msg := "external links are opened in the browser, not previewed in the sidebar"
	action := gen.OpenExternal
	return &gen.PreviewManifest{
		Kind:        kind,
		Renderer:    "builtin",
		Supported:   false,
		ExpiresAtMs: ptrInt64(now.Add(s.cfg.TicketTTL).UnixMilli()),
		Artifacts:   gen.PreviewArtifacts{},
		Unsupported: &gen.PreviewUnsupported{
			Code:            ptrString("EXTERNAL_URL"),
			Message:         &msg,
			SuggestedAction: &action,
		},
	}
}

func (s *Service) buildManifest(info FileInfo, realPath string, st os.FileInfo, token string, now time.Time, allow func(string) bool) *gen.PreviewManifest {
	etag := FileETag(st.Size(), st.ModTime().UnixMilli())
	size := st.Size()
	fileURL := previewFileURL(token)
	m := &gen.PreviewManifest{
		Kind:        info.Kind,
		Renderer:    "builtin",
		Mime:        ptrString(info.MIME),
		Size:        &size,
		Etag:        &etag,
		ModifiedAt:  ptrString(st.ModTime().UTC().Format(time.RFC3339)),
		Supported:   true,
		ExpiresAtMs: ptrInt64(now.Add(s.cfg.TicketTTL).UnixMilli()),
	}
	artifacts := gen.PreviewArtifacts{}
	extras := map[string]any{}

	makeArtifact := func(mime string) *gen.PreviewArtifactURL {
		return &gen.PreviewArtifactURL{
			Url:  ptrString(fileURL),
			Mime: ptrString(mime),
			Size: &size,
			Etag: &etag,
		}
	}

	switch info.Class {
	case ClassMarkdown:
		m.Kind = gen.Markdown
		m.Modes = &[]string{"rendered", "source"}
		m.Encoding = ptrEncoding(gen.Utf8)
		m.IsBinary = ptrBool(false)
		m.LanguageId = ptrString(info.LanguageID)
		truncated := s.textLimits(m, st.Size())
		if allow("text") {
			artifacts.Text = &gen.PreviewTextArtifact{
				Url:        ptrString(fileURL),
				ChunkSize:  ptrInt(int(s.textChunkBytes())),
				TotalBytes: &size,
				Etag:       &etag,
			}
		}
		if allow("download") {
			artifacts.Download = makeArtifact(info.MIME)
		}
		extras["base_dir"] = filepath.Dir(realPath)
		extras["markdown_variant"] = info.MarkdownVariant
		extras["truncated"] = truncated
		if info.MarkdownVariant == "mdx" {
			extras["warnings"] = []string{"mdx_jsx_not_executed"}
		}

	case ClassImage:
		m.Kind = gen.Image
		m.Modes = &[]string{"image"}
		m.IsBinary = ptrBool(true)
		if allow("image_original") {
			artifacts.ImageOriginal = makeArtifact(info.MIME)
		}
		if allow("download") {
			artifacts.Download = makeArtifact(info.MIME)
		}
		if info.IsSVG {
			extras["is_svg"] = true
			if info.SVGHasScript {
				extras["warnings"] = []string{"svg_contains_script"}
			}
		}

	case ClassSource:
		m.Kind = gen.Source
		m.Modes = &[]string{"source"}
		m.Encoding = ptrEncoding(gen.Utf8)
		m.IsBinary = ptrBool(false)
		m.LanguageId = ptrString(info.LanguageID)
		truncated := s.textLimits(m, st.Size())
		if allow("text") {
			artifacts.Text = &gen.PreviewTextArtifact{
				Url:        ptrString(fileURL),
				ChunkSize:  ptrInt(int(s.textChunkBytes())),
				TotalBytes: &size,
				Etag:       &etag,
			}
		}
		if allow("download") {
			artifacts.Download = makeArtifact(info.MIME)
		}
		extras["truncated"] = truncated

	case ClassOfficeCADReserved:
		m.Kind = info.Kind
		m.Modes = &[]string{"download"}
		m.IsBinary = ptrBool(true)
		m.Supported = false
		action := gen.Download
		m.Unsupported = &gen.PreviewUnsupported{
			Code:            ptrString("UNSUPPORTED_TYPE"),
			Message:         ptrString("online preview for this file type is not implemented yet; download and open locally"),
			SuggestedAction: &action,
		}
		m.Conversion = &gen.PreviewConversion{
			State: gen.PreviewConversionStateFailed,
			Error: &gen.PreviewConversionError{
				Code:    ptrString("NOT_IMPLEMENTED"),
				Message: ptrString("office/cad/pdf conversion is reserved for a future provider"),
			},
		}
		switch info.Kind {
		case gen.OfficeDoc, gen.OfficeSheet, gen.OfficeSlide, gen.Pdf:
			count := 0
			items := []gen.PreviewPageItem{}
			artifacts.Pages = &gen.PreviewPages{Count: &count, Items: &items}
		case gen.CadDrawing:
			layers := []gen.PreviewLayer{}
			artifacts.Layers = &layers
		}
		if allow("download") {
			artifacts.Download = makeArtifact(info.MIME)
		}
		extras["reserved_kind"] = string(info.Kind)

	default: // ClassBinaryUnsupported
		m.Kind = gen.Source
		m.Mime = ptrString("application/octet-stream")
		m.IsBinary = ptrBool(true)
		m.Supported = false
		action := gen.Download
		m.Unsupported = &gen.PreviewUnsupported{
			Code:            ptrString("BINARY_UNSUPPORTED"),
			Message:         ptrString("binary or non-UTF-8 files cannot be previewed as text"),
			SuggestedAction: &action,
		}
		if allow("download") {
			artifacts.Download = makeArtifact("application/octet-stream")
		}
	}

	if len(extras) > 0 {
		artifacts.AdditionalProperties = extras
	}
	m.Artifacts = artifacts
	return m
}

// textChunkBytes is the advertised text chunk step (ChunkMaxBytes).
func (s *Service) textChunkBytes() int64 {
	return s.cfg.ChunkMaxBytes
}

// chunkLimitFor returns the maximum bytes written by a default (no Range)
// stream response for the given file class: bounded by ChunkMaxBytes and, for
// text-class previews, by MaxTextFileBytes (default 2 MiB). Explicit Range
// requests are bounded by ChunkMaxBytes.
func (s *Service) chunkLimitFor(info FileInfo) int64 {
	if info.Class == ClassMarkdown || info.Class == ClassSource {
		if s.cfg.MaxTextFileBytes < s.cfg.ChunkMaxBytes {
			return s.cfg.MaxTextFileBytes
		}
	}
	return s.cfg.ChunkMaxBytes
}

// textLimits populates PreviewLimits for text-like previews and returns
// whether the file exceeds MaxTextFileBytes.
func (s *Service) textLimits(m *gen.PreviewManifest, total int64) bool {
	loaded := total
	truncated := false
	if loaded > s.cfg.MaxTextFileBytes {
		loaded = s.cfg.MaxTextFileBytes
		truncated = true
	}
	highlight := total <= HighlightMaxBytes
	maxLine := s.cfg.MaxLineChars
	m.Limits = &gen.PreviewLimits{
		LoadedBytesCap:   &loaded,
		TotalBytes:       &total,
		TruncatedByCap:   &truncated,
		HighlightEnabled: &highlight,
		MaxLineChars:     &maxLine,
	}
	return truncated
}

var markdownImagePattern = regexp.MustCompile(`!\[[^\]]*\]\(([^)]+)\)`)

// MarkdownAsset describes a resolved local image referenced from a Markdown
// document, with a ready-to-use ticketed stream URL.
type MarkdownAsset struct {
	Link     string
	RealPath string
	URL      string
	MIME     string
	Size     int64
	Etag     string
	Kind     gen.PreviewKind
	IsSVG    bool
}

// ResolveMarkdownAssets scans Markdown content for local relative image
// references (based on the Markdown file's own directory), resolves each
// through the path policy and returns ticketed stream URLs. External URLs,
// data URIs and links that fail the path policy are skipped.
func (s *Service) ResolveMarkdownAssets(ctx context.Context, userID string, markdownRealPath string, content []byte) ([]MarkdownAsset, error) {
	if strings.TrimSpace(userID) == "" {
		return nil, ErrUnauthorized
	}
	baseDir := filepath.Dir(markdownRealPath)
	now := s.now()
	matches := markdownImagePattern.FindAllSubmatch(content, -1)
	assets := make([]MarkdownAsset, 0, len(matches))
	for _, match := range matches {
		link := parseMarkdownLinkTarget(string(match[1]))
		if link == "" || isExternalLink(link) {
			continue
		}
		if unescaped, err := url.PathUnescape(link); err == nil {
			link = unescaped
		}
		candidate := link
		if !filepath.IsAbs(candidate) {
			candidate = filepath.Join(baseDir, filepath.FromSlash(candidate))
		}
		realPath, err := s.policy.Resolve(ctx, userID, candidate)
		if err != nil {
			continue
		}
		st, err := os.Stat(realPath)
		if err != nil || st.IsDir() || !st.Mode().IsRegular() {
			continue
		}
		prefix, err := firstNBytes(realPath, sniffBytes)
		if err != nil {
			continue
		}
		info := ClassifyFileDetails(filepath.Base(realPath), realPath, prefix)
		if info.Class != ClassImage {
			continue
		}
		if st.Size() > s.cfg.MaxImageBytes {
			continue
		}
		token, _, err := s.signer.Issue(realPath, st.Size(), st.ModTime().UnixMilli(), userID, now)
		if err != nil {
			continue
		}
		assets = append(assets, MarkdownAsset{
			Link:     link,
			RealPath: realPath,
			URL:      previewFileURL(token),
			MIME:     info.MIME,
			Size:     st.Size(),
			Etag:     FileETag(st.Size(), st.ModTime().UnixMilli()),
			Kind:     info.Kind,
			IsSVG:    info.IsSVG,
		})
	}
	return assets, nil
}

func parseMarkdownLinkTarget(inner string) string {
	target := strings.TrimSpace(inner)
	if target == "" {
		return ""
	}
	if strings.HasPrefix(target, "<") {
		if end := strings.IndexByte(target, '>'); end > 1 {
			return strings.TrimSpace(target[1:end])
		}
		return ""
	}
	fields := strings.Fields(target)
	if len(fields) == 0 {
		return ""
	}
	return strings.Trim(fields[0], `"'`)
}

func isExternalLink(link string) bool {
	lower := strings.ToLower(link)
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") ||
		strings.HasPrefix(lower, "//") || strings.HasPrefix(lower, "data:") ||
		strings.HasPrefix(lower, "mailto:") || strings.HasPrefix(lower, "#") {
		return true
	}
	return false
}

func ptrString(v string) *string { return &v }
func ptrInt(v int) *int          { return &v }
func ptrInt64(v int64) *int64    { return &v }
func ptrBool(v bool) *bool       { return &v }
func ptrEncoding(v gen.PreviewManifestEncoding) *gen.PreviewManifestEncoding {
	return &v
}
