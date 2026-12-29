// Package preview implements the reference-material preview module
// (docs/PLAN.md §7.6): path security policy (whitelist + sensitive-file
// blacklist), stateless HMAC-SHA256 preview tickets, PreviewManifest signing
// and bounded Range/ETag/304 streaming.
package preview

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/simiooo/kimimi-gateway/protocol"
	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

// Gateway error-code aliases used by preview (see protocol/errors.go).
const (
	CodePathForbiddenByPolicy = protocol.CodePathForbiddenByPolicy // 42007
	CodeUploadTooLarge        = protocol.CodeUploadTooLarge        // 42008
	CodeFileNotFound          = 40401
	CodeValidationFailed      = protocol.CodeValidationFailed // 40001
	CodeTicketInvalid         = 40101
	CodeInternalError         = protocol.CodeInternalError // 50001
	CodeRouteNotFound         = 40400
	CodeMethodNotAllowed      = 40500
	CodeRangeNotSatisfiable   = 41600
)

// Stable policy rejection reasons reported in details.reason.
const (
	ReasonOutsideRoots       = "PATH_OUTSIDE_ROOTS"
	ReasonSensitiveFile      = "SENSITIVE_FILE"
	ReasonSensitiveDir       = "SENSITIVE_DIR"
	ReasonInvalidPath        = "INVALID_PATH"
	ReasonNoAllowedRoots     = "NO_ALLOWED_ROOTS"
	ReasonRootResolutionFail = "ROOT_RESOLUTION_FAILED"
)

// Sentinel errors returned by path/stream resolution.
var (
	ErrPathNotFound   = errors.New("preview: file not found")
	ErrIsDirectory    = errors.New("preview: path is a directory")
	ErrNotRegularFile = errors.New("preview: path is not a regular file")
)

// ProjectRootsResolver returns the absolute directory roots the user is
// allowed to preview (project roots, additional_dirs and session cwd),
// computed by the caller from the ACL store. Returning an empty slice means
// the user has no readable roots and every request is denied (fail-closed).
type ProjectRootsResolver func(ctx context.Context, userID string) ([]string, error)

// PolicyError maps to HTTP 403 + code 42007. It deliberately carries only
// the rejected file's basename, never the allowed roots or other private
// directory names.
type PolicyError struct {
	Code     int
	Reason   string
	FileName string
}

func (e *PolicyError) Error() string {
	return fmt.Sprintf("preview: path forbidden (%s)", e.Reason)
}

// GatewayCode returns 42007 for envelope serialization.
func (e *PolicyError) GatewayCode() int {
	if e.Code == 0 {
		return CodePathForbiddenByPolicy
	}
	return e.Code
}

func policyErr(reason, rawPath string) *PolicyError {
	name := ""
	if rawPath != "" {
		cleaned := filepath.Clean(rawPath)
		base := filepath.Base(cleaned)
		if base != "." && base != string(filepath.Separator) {
			name = base
		}
	}
	return &PolicyError{Code: CodePathForbiddenByPolicy, Reason: reason, FileName: name}
}

// Policy enforces the preview path boundary: hard sensitive-file/system-dir
// blacklist first, then the union of AllowedParentRoots and the per-user
// ProjectRootsResolver result (PLAN §7.6(C), §20.8).
type Policy struct {
	parentRoots []string
	resolver    ProjectRootsResolver
}

// NewPolicy builds a Policy from static allowed parent roots and a dynamic
// per-user roots resolver. Invalid (non-absolute/empty) static roots are
// ignored; the policy fails closed when no root is usable.
func NewPolicy(allowedParentRoots []string, resolver ProjectRootsResolver) *Policy {
	normalized := make([]string, 0, len(allowedParentRoots))
	seen := make(map[string]bool, len(allowedParentRoots))
	for _, raw := range allowedParentRoots {
		root, ok := normalizeRoot(raw)
		if !ok || seen[root] {
			continue
		}
		seen[root] = true
		normalized = append(normalized, root)
	}
	return &Policy{parentRoots: normalized, resolver: resolver}
}

func normalizeRoot(raw string) (string, bool) {
	if strings.TrimSpace(raw) == "" || strings.IndexByte(raw, 0) >= 0 {
		return "", false
	}
	if !filepath.IsAbs(raw) {
		return "", false
	}
	clean := filepath.Clean(raw)
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return clean, true
		}
		return "", false
	}
	return filepath.Clean(resolved), true
}

func (p *Policy) effectiveRoots(ctx context.Context, userID string) ([]string, error) {
	roots := make([]string, 0, len(p.parentRoots)+4)
	seen := make(map[string]bool, len(p.parentRoots)+4)
	add := func(root string) {
		if root == "" || seen[root] {
			return
		}
		seen[root] = true
		roots = append(roots, root)
	}
	for _, r := range p.parentRoots {
		add(r)
	}
	if p.resolver != nil {
		userRoots, err := p.resolver(ctx, userID)
		if err != nil {
			return nil, policyErr(ReasonRootResolutionFail, "")
		}
		for _, raw := range userRoots {
			if root, ok := normalizeRoot(raw); ok {
				add(root)
			}
		}
	}
	return roots, nil
}

// Resolve canonicalizes rawPath (Clean + Abs + EvalSymlinks), applies the
// hard blacklist to both the lexical path and the final realpath, and
// requires the realpath to lie inside the user's allowed roots. Relative
// paths are resolved against each allowed root in order and the first
// existing candidate is used. Returns the final real absolute path.
func (p *Policy) Resolve(ctx context.Context, userID, rawPath string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if strings.TrimSpace(rawPath) == "" || strings.IndexByte(rawPath, 0) >= 0 {
		return "", policyErr(ReasonInvalidPath, rawPath)
	}
	roots, err := p.effectiveRoots(ctx, userID)
	if err != nil {
		return "", err
	}
	if len(roots) == 0 {
		return "", policyErr(ReasonNoAllowedRoots, rawPath)
	}

	candidates := make([]string, 0, 1)
	if filepath.IsAbs(rawPath) {
		candidates = append(candidates, filepath.Clean(rawPath))
	} else {
		for _, root := range roots {
			candidates = append(candidates, filepath.Clean(filepath.Join(root, rawPath)))
		}
	}

	for _, candidate := range candidates {
		if reason, bad := checkSensitivePath(candidate); bad {
			return "", policyErr(reason, candidate)
		}
		if !withinAnyRoot(candidate, roots) {
			return "", policyErr(ReasonOutsideRoots, candidate)
		}
		if _, statErr := os.Lstat(candidate); statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return "", policyErr(ReasonInvalidPath, candidate)
		}
		realPath, evalErr := filepath.EvalSymlinks(candidate)
		if evalErr != nil {
			if errors.Is(evalErr, os.ErrNotExist) {
				continue
			}
			return "", policyErr(ReasonInvalidPath, candidate)
		}
		realPath = filepath.Clean(realPath)
		if reason, bad := checkSensitivePath(realPath); bad {
			return "", policyErr(reason, realPath)
		}
		if !withinAnyRoot(realPath, roots) {
			return "", policyErr(ReasonOutsideRoots, candidate)
		}
		return realPath, nil
	}
	return "", ErrPathNotFound
}

func withinAnyRoot(path string, roots []string) bool {
	for _, root := range roots {
		if isWithinRoot(path, root) {
			return true
		}
	}
	return false
}

func isWithinRoot(path, root string) bool {
	if path == root {
		return true
	}
	if root == string(filepath.Separator) {
		return strings.HasPrefix(path, root)
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
}

var sensitiveDirNames = map[string]bool{
	".ssh":    true,
	".gnupg":  true,
	".aws":    true,
	".kube":   true,
	".docker": true,
	".git":    true,
}

var sensitiveSystemTopDirs = map[string]bool{
	"etc":  true,
	"proc": true,
	"sys":  true,
	"dev":  true,
	"boot": true,
}

var sensitiveExactNames = map[string]bool{
	".env":             true,
	"id_rsa":           true,
	"id_dsa":           true,
	"id_ecdsa":         true,
	"id_ed25519":       true,
	"credentials":      true,
	".netrc":           true,
	".npmrc":           true,
	".pgpass":          true,
	".git-credentials": true,
	"server.token":     true,
	"hook_secret":      true,
	"bootstrap_token":  true,
}

var sensitivePrefixes = []string{
	"id_rsa",
	"id_dsa",
	"id_ecdsa",
	"id_ed25519",
}

var sensitiveSuffixes = []string{
	".pem",
	".key",
	".p12",
	".pfx",
	".jks",
	".keystore",
}

var allowedEnvTemplates = map[string]bool{
	".env.example": true,
	".env.sample":  true,
}

func isSensitiveName(name string) bool {
	lower := strings.ToLower(name)
	if lower == "" {
		return false
	}
	if sensitiveExactNames[lower] {
		return true
	}
	if strings.HasPrefix(lower, ".env.") && !allowedEnvTemplates[lower] {
		return true
	}
	for _, prefix := range sensitivePrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	for _, suffix := range sensitiveSuffixes {
		if strings.HasSuffix(lower, suffix) {
			return true
		}
	}
	return false
}

// checkSensitivePath applies the hard blacklist. It returns (reason, true)
// when the path must always be rejected regardless of any whitelist.
func checkSensitivePath(p string) (string, bool) {
	slash := filepath.ToSlash(p)
	trimmed := strings.TrimPrefix(slash, "/")
	trimmed = strings.TrimSuffix(trimmed, "/")
	if trimmed == "" {
		return "", false
	}
	segments := strings.Split(trimmed, "/")

	// Basename-specific sensitive file check first so .ssh/id_rsa reports
	// SENSITIVE_FILE while .ssh/config reports SENSITIVE_DIR.
	if isSensitiveName(segments[len(segments)-1]) {
		return ReasonSensitiveFile, true
	}

	// System top-level directories (/etc, /proc, /sys, /dev, /boot) are
	// hard-forbidden even when the whitelist root is configured as "/".
	if len(segments) > 0 && sensitiveSystemTopDirs[strings.ToLower(segments[0])] {
		return ReasonSensitiveDir, true
	}

	for i, seg := range segments {
		lower := strings.ToLower(seg)
		if sensitiveDirNames[lower] {
			return ReasonSensitiveDir, true
		}
		if i < len(segments)-1 && isSensitiveName(seg) {
			return ReasonSensitiveFile, true
		}
	}
	return "", false
}

// FileClass is the top-level preview classification of a file.
type FileClass string

const (
	ClassMarkdown          FileClass = "markdown"
	ClassImage             FileClass = "image"
	ClassSource            FileClass = "source"
	ClassBinaryUnsupported FileClass = "binary_unsupported"
	ClassOfficeCADReserved FileClass = "office_cad_reserved"
)

// FileInfo carries the classification details consumed by the manifest and
// stream handlers.
type FileInfo struct {
	Class           FileClass
	Kind            gen.PreviewKind
	MIME            string
	LanguageID      string
	Extension       string
	IsSVG           bool
	IsBinary        bool
	MarkdownVariant string // "" | "md" | "mdx"
	SVGHasScript    bool
}

var imageMIMEByExt = map[string]string{
	".png":  "image/png",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".webp": "image/webp",
	".gif":  "image/gif",
}

var reservedKindsByExt = map[string]gen.PreviewKind{
	".doc":  gen.OfficeDoc,
	".docx": gen.OfficeDoc,
	".xls":  gen.OfficeSheet,
	".xlsx": gen.OfficeSheet,
	".ppt":  gen.OfficeSlide,
	".pptx": gen.OfficeSlide,
	".pdf":  gen.Pdf,
	".dwg":  gen.CadDrawing,
	".dxf":  gen.CadDrawing,
	".dwf":  gen.CadDrawing,
}

type sourceLanguage struct {
	mime string
	lang string
}

var sourceByExt = map[string]sourceLanguage{
	".go":         {"text/plain; charset=utf-8", "go"},
	".dart":       {"text/plain; charset=utf-8", "dart"},
	".ts":         {"text/plain; charset=utf-8", "typescript"},
	".tsx":        {"text/plain; charset=utf-8", "typescriptreact"},
	".js":         {"text/plain; charset=utf-8", "javascript"},
	".jsx":        {"text/plain; charset=utf-8", "javascriptreact"},
	".mjs":        {"text/plain; charset=utf-8", "javascript"},
	".cjs":        {"text/plain; charset=utf-8", "javascript"},
	".py":         {"text/plain; charset=utf-8", "python"},
	".rs":         {"text/plain; charset=utf-8", "rust"},
	".java":       {"text/plain; charset=utf-8", "java"},
	".kt":         {"text/plain; charset=utf-8", "kotlin"},
	".swift":      {"text/plain; charset=utf-8", "swift"},
	".c":          {"text/plain; charset=utf-8", "c"},
	".h":          {"text/plain; charset=utf-8", "c"},
	".cpp":        {"text/plain; charset=utf-8", "cpp"},
	".hpp":        {"text/plain; charset=utf-8", "cpp"},
	".cs":         {"text/plain; charset=utf-8", "csharp"},
	".rb":         {"text/plain; charset=utf-8", "ruby"},
	".php":        {"text/plain; charset=utf-8", "php"},
	".sh":         {"text/plain; charset=utf-8", "shell"},
	".bash":       {"text/plain; charset=utf-8", "shell"},
	".zsh":        {"text/plain; charset=utf-8", "shell"},
	".json":       {"application/json; charset=utf-8", "json"},
	".yaml":       {"text/plain; charset=utf-8", "yaml"},
	".yml":        {"text/plain; charset=utf-8", "yaml"},
	".toml":       {"text/plain; charset=utf-8", "toml"},
	".xml":        {"application/xml; charset=utf-8", "xml"},
	".html":       {"text/plain; charset=utf-8", "html"},
	".htm":        {"text/plain; charset=utf-8", "html"},
	".css":        {"text/plain; charset=utf-8", "css"},
	".scss":       {"text/plain; charset=utf-8", "scss"},
	".sql":        {"text/plain; charset=utf-8", "sql"},
	".txt":        {"text/plain; charset=utf-8", "plaintext"},
	".conf":       {"text/plain; charset=utf-8", "plaintext"},
	".ini":        {"text/plain; charset=utf-8", "plaintext"},
	".cfg":        {"text/plain; charset=utf-8", "plaintext"},
	".dockerfile": {"text/plain; charset=utf-8", "dockerfile"},
	".proto":      {"text/plain; charset=utf-8", "protobuf"},
	".vue":        {"text/plain; charset=utf-8", "vue"},
	".mod":        {"text/plain; charset=utf-8", "plaintext"},
	".sum":        {"text/plain; charset=utf-8", "plaintext"},
	".mk":         {"text/plain; charset=utf-8", "makefile"},
	".lock":       {"text/plain; charset=utf-8", "plaintext"},
}

var sourceByBaseName = map[string]sourceLanguage{
	"dockerfile":  {"text/plain; charset=utf-8", "dockerfile"},
	"makefile":    {"text/plain; charset=utf-8", "makefile"},
	"gnumakefile": {"text/plain; charset=utf-8", "makefile"},
}

// ClassifyFile classifies a file by name/extension and its leading bytes.
func ClassifyFile(name, realPath string, firstBytes []byte) FileClass {
	return ClassifyFileDetails(name, realPath, firstBytes).Class
}

// ClassifyFileDetails returns full classification metadata.
func ClassifyFileDetails(name, realPath string, firstBytes []byte) FileInfo {
	base := name
	if base == "" {
		base = realPath
	}
	base = filepath.Base(base)
	lowerBase := strings.ToLower(base)
	ext := strings.ToLower(filepath.Ext(lowerBase))

	info := FileInfo{Extension: ext}

	switch lowerBase {
	case "dockerfile":
		return finishTextInfo(info, sourceByBaseName["dockerfile"], firstBytes)
	case "makefile", "gnumakefile":
		return finishTextInfo(info, sourceByBaseName[lowerBase], firstBytes)
	}

	switch ext {
	case ".md", ".markdown":
		info.Kind = gen.Markdown
		info.MarkdownVariant = "md"
		return finishMarkdownInfo(info, "markdown", firstBytes)
	case ".mdx":
		info.Kind = gen.Markdown
		info.MarkdownVariant = "mdx"
		return finishMarkdownInfo(info, "mdx", firstBytes)
	case ".svg":
		info.Class = ClassImage
		info.Kind = gen.Image
		info.MIME = "image/svg+xml"
		info.IsSVG = true
		info.IsBinary = true
		info.SVGHasScript = svgContainsScript(firstBytes)
		return info
	}

	if mime, ok := imageMIMEByExt[ext]; ok {
		info.Class = ClassImage
		info.Kind = gen.Image
		info.MIME = mime
		info.IsBinary = true
		return info
	}

	if kind, ok := reservedKindsByExt[ext]; ok {
		info.Class = ClassOfficeCADReserved
		info.Kind = kind
		info.MIME = reservedMIME(kind)
		info.IsBinary = true
		return info
	}

	if lang, ok := sourceByExt[ext]; ok {
		return finishTextInfo(info, lang, firstBytes)
	}

	// Unknown extension: treat valid UTF-8 text without NUL bytes as source
	// text, anything else as unsupported binary.
	detected := http.DetectContentType(firstBytes)
	if isTextPrefix(firstBytes) && (strings.HasPrefix(detected, "text/") || strings.Contains(detected, "json") || strings.Contains(detected, "xml")) {
		info.Class = ClassSource
		info.Kind = gen.Source
		info.MIME = "text/plain; charset=utf-8"
		info.LanguageID = "plaintext"
		info.IsBinary = false
		return info
	}
	info.Class = ClassBinaryUnsupported
	info.Kind = gen.Source
	info.MIME = "application/octet-stream"
	info.IsBinary = true
	return info
}

func finishMarkdownInfo(info FileInfo, languageID string, firstBytes []byte) FileInfo {
	if !isTextPrefix(firstBytes) {
		info.Class = ClassBinaryUnsupported
		info.Kind = gen.Source
		info.MIME = "application/octet-stream"
		info.LanguageID = ""
		info.MarkdownVariant = ""
		info.IsBinary = true
		return info
	}
	info.Class = ClassMarkdown
	info.MIME = "text/markdown; charset=utf-8"
	info.LanguageID = languageID
	info.IsBinary = false
	return info
}

func finishTextInfo(info FileInfo, lang sourceLanguage, firstBytes []byte) FileInfo {
	if !isTextPrefix(firstBytes) {
		info.Class = ClassBinaryUnsupported
		info.Kind = gen.Source
		info.MIME = "application/octet-stream"
		info.IsBinary = true
		return info
	}
	info.Class = ClassSource
	info.Kind = gen.Source
	info.MIME = lang.mime
	info.LanguageID = lang.lang
	info.IsBinary = false
	return info
}

func reservedMIME(kind gen.PreviewKind) string {
	switch kind {
	case gen.OfficeDoc:
		return "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	case gen.OfficeSheet:
		return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case gen.OfficeSlide:
		return "application/vnd.openxmlformats-officedocument.presentationml.presentation"
	case gen.Pdf:
		return "application/pdf"
	case gen.CadDrawing:
		return "application/acad"
	default:
		return "application/octet-stream"
	}
}

func svgContainsScript(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	return bytes.Contains(bytes.ToLower(data), []byte("<script"))
}

func trimPartialRune(b []byte) []byte {
	for i := 1; i <= 3 && i <= len(b); i++ {
		if utf8.RuneStart(b[len(b)-i]) {
			if utf8.FullRune(b[len(b)-i:]) {
				return b
			}
			return b[:len(b)-i]
		}
	}
	return b
}

// isTextPrefix reports whether the leading bytes contain no NUL and are
// valid UTF-8 (allowing an incomplete trailing rune at the 8 KiB boundary).
func isTextPrefix(data []byte) bool {
	if bytes.IndexByte(data, 0) >= 0 {
		return false
	}
	return utf8.Valid(trimPartialRune(data))
}

// firstNBytes reads up to n leading bytes from path.
func firstNBytes(path string, n int) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrPathNotFound
		}
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, n)
	read, err := f.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) && read == 0 {
		return nil, err
	}
	return buf[:read], nil
}
