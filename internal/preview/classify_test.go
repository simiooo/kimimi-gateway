package preview

import (
	"bytes"
	"testing"

	"github.com/simiooo/kimimi-gateway/protocol/gen"
)

func TestClassifyMarkdownExtensions(t *testing.T) {
	content := []byte("# Title\n")
	for _, name := range []string{"a.md", "b.markdown", "c.MD"} {
		info := ClassifyFileDetails(name, "/tmp/"+name, content)
		if info.Class != ClassMarkdown || info.Kind != gen.Markdown {
			t.Fatalf("%s: class=%s kind=%s", name, info.Class, info.Kind)
		}
		if info.MIME != "text/markdown; charset=utf-8" {
			t.Fatalf("%s: mime=%q", name, info.MIME)
		}
		if info.MarkdownVariant != "md" {
			t.Fatalf("%s: variant=%q", name, info.MarkdownVariant)
		}
		if info.IsBinary {
			t.Fatalf("%s: should not be binary", name)
		}
	}
}

func TestClassifyMDX(t *testing.T) {
	info := ClassifyFileDetails("doc.mdx", "/tmp/doc.mdx", []byte("# Doc\n<Component />"))
	if info.Class != ClassMarkdown || info.Kind != gen.Markdown {
		t.Fatalf("class=%s kind=%s", info.Class, info.Kind)
	}
	if info.MarkdownVariant != "mdx" || info.LanguageID != "mdx" {
		t.Fatalf("variant=%q lang=%q", info.MarkdownVariant, info.LanguageID)
	}
}

func TestClassifyImageExtensions(t *testing.T) {
	cases := map[string]string{
		"a.png":  "image/png",
		"a.jpg":  "image/jpeg",
		"a.jpeg": "image/jpeg",
		"a.webp": "image/webp",
		"a.gif":  "image/gif",
	}
	for name, wantMIME := range cases {
		info := ClassifyFileDetails(name, "/tmp/"+name, []byte{0x89, 'P', 'N', 'G'})
		if info.Class != ClassImage || info.Kind != gen.Image {
			t.Fatalf("%s: class=%s kind=%s", name, info.Class, info.Kind)
		}
		if info.MIME != wantMIME {
			t.Fatalf("%s: mime=%q want %q", name, info.MIME, wantMIME)
		}
		if info.IsSVG {
			t.Fatalf("%s: unexpected is_svg", name)
		}
	}
}

func TestClassifySVG(t *testing.T) {
	clean := []byte(`<svg xmlns="http://www.w3.org/2000/svg"><rect width="1" height="1"/></svg>`)
	info := ClassifyFileDetails("icon.svg", "/tmp/icon.svg", clean)
	if info.Class != ClassImage || info.Kind != gen.Image {
		t.Fatalf("class=%s kind=%s", info.Class, info.Kind)
	}
	if !info.IsSVG || info.MIME != "image/svg+xml" {
		t.Fatalf("is_svg=%v mime=%q", info.IsSVG, info.MIME)
	}
	if info.SVGHasScript {
		t.Fatalf("clean svg should not be flagged")
	}

	malicious := []byte(`<svg><SCRIPT>alert(1)</SCRIPT></svg>`)
	bad := ClassifyFileDetails("evil.svg", "/tmp/evil.svg", malicious)
	if !bad.IsSVG || !bad.SVGHasScript {
		t.Fatalf("script svg should be flagged: is_svg=%v has_script=%v", bad.IsSVG, bad.SVGHasScript)
	}
}

func TestSVGContainsScript(t *testing.T) {
	cases := []struct {
		data []byte
		want bool
	}{
		{[]byte("<svg></svg>"), false},
		{[]byte("<svg><script>x</script></svg>"), true},
		{[]byte("<svg><ScRiPt src=x></ScRiPt></svg>"), true},
		{nil, false},
	}
	for _, tc := range cases {
		if got := svgContainsScript(tc.data); got != tc.want {
			t.Fatalf("data=%q got=%v want=%v", tc.data, got, tc.want)
		}
	}
}

func TestClassifySourceExtensions(t *testing.T) {
	cases := map[string]string{
		"main.go":       "go",
		"app.dart":      "dart",
		"index.ts":      "typescript",
		"view.tsx":      "typescriptreact",
		"script.js":     "javascript",
		"main.py":       "python",
		"lib.rs":        "rust",
		"Main.java":     "java",
		"Main.kt":       "kotlin",
		"main.c":        "c",
		"main.cpp":      "cpp",
		"main.cs":       "csharp",
		"script.rb":     "ruby",
		"index.php":     "php",
		"run.sh":        "shell",
		"config.json":   "json",
		"config.yaml":   "yaml",
		"config.yml":    "yaml",
		"config.toml":   "toml",
		"page.html":     "html",
		"style.css":     "css",
		"style.scss":    "scss",
		"query.sql":     "sql",
		"notes.txt":     "plaintext",
		"app.conf":      "plaintext",
		"service.proto": "protobuf",
		"App.vue":       "vue",
		"Main.swift":    "swift",
	}
	for name, wantLang := range cases {
		info := ClassifyFileDetails(name, "/tmp/"+name, []byte("package main\n"))
		if info.Class != ClassSource || info.Kind != gen.Source {
			t.Fatalf("%s: class=%s kind=%s", name, info.Class, info.Kind)
		}
		if info.LanguageID != wantLang {
			t.Fatalf("%s: lang=%q want %q", name, info.LanguageID, wantLang)
		}
		if info.IsBinary {
			t.Fatalf("%s: should not be binary", name)
		}
	}
}

func TestClassifySpecialSourceFiles(t *testing.T) {
	for _, name := range []string{"Dockerfile", "Makefile", "go.mod", "go.sum"} {
		info := ClassifyFileDetails(name, "/tmp/"+name, []byte("all:\n\techo hi\n"))
		if info.Class != ClassSource {
			t.Fatalf("%s: class=%s", name, info.Class)
		}
	}
	if info := ClassifyFileDetails("Dockerfile", "/tmp/Dockerfile", []byte("FROM scratch\n")); info.LanguageID != "dockerfile" {
		t.Fatalf("Dockerfile lang=%q", info.LanguageID)
	}
	if info := ClassifyFileDetails("Makefile", "/tmp/Makefile", []byte("all:\n")); info.LanguageID != "makefile" {
		t.Fatalf("Makefile lang=%q", info.LanguageID)
	}
}

func TestClassifyBinaryNULBytes(t *testing.T) {
	data := []byte("package main\x00\x01\x02")
	for _, name := range []string{"main.go", "notes.txt", "README.md", "doc.mdx", "unknown.xyz"} {
		info := ClassifyFileDetails(name, "/tmp/"+name, data)
		if info.Class != ClassBinaryUnsupported {
			t.Fatalf("%s: class=%s want binary unsupported", name, info.Class)
		}
		if !info.IsBinary {
			t.Fatalf("%s: IsBinary should be true", name)
		}
		if info.Kind != gen.Source {
			t.Fatalf("%s: kind=%s", name, info.Kind)
		}
	}
}

func TestClassifyInvalidUTF8IsBinaryUnsupported(t *testing.T) {
	invalid := []byte{0xff, 0xfe, 0xfd, 'a', 'b'}
	for _, name := range []string{"main.go", "notes.txt", "README.md"} {
		info := ClassifyFileDetails(name, "/tmp/"+name, invalid)
		if info.Class != ClassBinaryUnsupported {
			t.Fatalf("%s: class=%s want binary unsupported", name, info.Class)
		}
	}
}

func TestClassifyUnknownTextIsSource(t *testing.T) {
	info := ClassifyFileDetails("README", "/tmp/README", []byte("hello world\n"))
	if info.Class != ClassSource || info.Kind != gen.Source {
		t.Fatalf("class=%s kind=%s", info.Class, info.Kind)
	}
	if info.LanguageID != "plaintext" {
		t.Fatalf("lang=%q", info.LanguageID)
	}
}

func TestClassifyUnknownBinaryIsUnsupported(t *testing.T) {
	data := []byte{0x00, 0x01, 0x02, 0xff}
	info := ClassifyFileDetails("blob.bin", "/tmp/blob.bin", data)
	if info.Class != ClassBinaryUnsupported {
		t.Fatalf("class=%s want binary unsupported", info.Class)
	}
	if info.Kind != gen.Source || !info.IsBinary {
		t.Fatalf("kind=%s is_binary=%v", info.Kind, info.IsBinary)
	}
}

func TestClassifyEmptyFileAsSource(t *testing.T) {
	info := ClassifyFileDetails("empty.go", "/tmp/empty.go", nil)
	if info.Class != ClassSource || info.IsBinary {
		t.Fatalf("class=%s is_binary=%v", info.Class, info.IsBinary)
	}
}

func TestClassifyOfficeAndCADReserved(t *testing.T) {
	cases := map[string]gen.PreviewKind{
		"report.docx": gen.OfficeDoc,
		"old.doc":     gen.OfficeDoc,
		"sheet.xlsx":  gen.OfficeSheet,
		"old.xls":     gen.OfficeSheet,
		"slides.pptx": gen.OfficeSlide,
		"old.ppt":     gen.OfficeSlide,
		"drawing.dwg": gen.CadDrawing,
		"drawing.dxf": gen.CadDrawing,
		"drawing.dwf": gen.CadDrawing,
		"manual.pdf":  gen.Pdf,
	}
	for name, wantKind := range cases {
		info := ClassifyFileDetails(name, "/tmp/"+name, []byte("PK\x03\x04"))
		if info.Class != ClassOfficeCADReserved {
			t.Fatalf("%s: class=%s", name, info.Class)
		}
		if info.Kind != wantKind {
			t.Fatalf("%s: kind=%s want %s", name, info.Kind, wantKind)
		}
	}
}

func TestClassifyFileWrapper(t *testing.T) {
	if got := ClassifyFile("a.png", "/tmp/a.png", nil); got != ClassImage {
		t.Fatalf("ClassifyFile=%s want image", got)
	}
	if got := ClassifyFile("a.py", "/tmp/a.py", []byte("print(1)")); got != ClassSource {
		t.Fatalf("ClassifyFile=%s want source", got)
	}
}

func TestIsTextPrefixHandlesTruncatedUTF8Boundary(t *testing.T) {
	// A valid UTF-8 file cut at an 8 KiB boundary in the middle of a rune.
	data := append(bytes.Repeat([]byte("a"), 8191), 0xe4) // first byte of 中
	if !isTextPrefix(data) {
		t.Fatalf("truncated UTF-8 boundary should still be treated as text")
	}
	if isTextPrefix(append(bytes.Repeat([]byte("a"), 100), 0x80)) {
		t.Fatalf("lone continuation byte must be invalid UTF-8")
	}
	if isTextPrefix([]byte("abc\x00def")) {
		t.Fatalf("NUL must not be text")
	}
}
