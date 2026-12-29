package e2e

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestGatewayAttachmentPreviewE2E(t *testing.T) {
	requireKIME2E(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	env := startGatewayEnv(t, ctx)
	wsID := env.createUpstreamWorkspace("attach-preview-e2e")

	// --- Attachment chunked upload -> upstream transfer -> thumb ---
	img := image.NewRGBA(image.Rect(0, 0, 64, 40))
	for y := 0; y < 40; y++ {
		for x := 0; x < 64; x++ {
			img.SetRGBA(x, y, color.RGBA{R: uint8(x * 4), G: uint8(y * 6), B: 160, A: 255})
		}
	}
	var jbuf bytes.Buffer
	if err := jpeg.Encode(&jbuf, img, &jpeg.Options{Quality: 85}); err != nil {
		t.Fatalf("encode jpeg: %v", err)
	}
	jpegBytes := jbuf.Bytes()
	if len(jpegBytes) < 30 {
		t.Fatalf("unexpectedly tiny jpeg: %d bytes", len(jpegBytes))
	}
	third := len(jpegBytes) / 3
	chunks := [][]byte{jpegBytes[:third], jpegBytes[third : 2*third], jpegBytes[2*third:]}

	const attID = "e2e_file_att_01"
	putPath := "/api/v1/attachments/" + attID + "?name=test.jpg&mime_type=image/jpeg&kind=image"
	offset := 0
	for i, chunk := range chunks {
		headers := map[string]string{
			"Content-Type":  "application/octet-stream",
			"Upload-Offset": strconv.Itoa(offset),
			"Upload-Length": strconv.Itoa(len(jpegBytes)),
		}
		st, raw, resp := env.do(http.MethodPut, putPath, env.adminToken, headers, chunk)
		if st != http.StatusOK || resp.Code != 0 {
			t.Fatalf("upload chunk %d offset=%d: status=%d code=%d body=%s\nlogs:\n%s", i, offset, st, resp.Code, raw, env.h.Logs())
		}
		offset += len(chunk)
		t.Logf("upload chunk %d/%d offset=%d->%d state=%v bytes_received=%v", i+1, len(chunks), offset-len(chunk), offset, resp.Data["upload_state"], resp.Data["bytes_received"])
	}

	// Poll until the River worker copied the local blob upstream and generated a thumb.
	var attData map[string]any
	var upstreamFileID string
	pollUntil(t, 20*time.Second, 50*time.Millisecond, "attachment upload_state ready with upstream_file_id", func() bool {
		st, raw, resp := env.do(http.MethodGet, "/api/v1/attachments/"+attID, env.adminToken, nil, nil)
		if st != http.StatusOK || resp.Code != 0 {
			return false
		}
		state, _ := resp.Data["upload_state"].(string)
		fid, _ := resp.Data["upstream_file_id"].(string)
		if state == "failed" {
			t.Fatalf("attachment transfer failed: %s\nlogs:\n%s", raw, env.h.Logs())
		}
		if state == "ready" && fid != "" {
			attData = resp.Data
			upstreamFileID = fid
			return true
		}
		return false
	})
	t.Logf("attachment ready: upstream_file_id=%s file_id=%v size=%v sha256_len=%v", upstreamFileID, attData["file_id"], attData["size"], len(toString(attData["sha256"])))

	// Upstream CLI file service must serve the exact bytes.
	upToken, err := env.h.Tokens.Token()
	if err != nil || upToken == "" {
		t.Fatalf("read upstream token: %v", err)
	}
	upURL := env.h.BaseURL + "/api/v1/files/" + url.PathEscape(upstreamFileID)
	st, upHeaders, upBody := env.rawHTTP(http.MethodGet, upURL, upToken, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("upstream file GET: status=%d body=%s", st, string(upBody))
	}
	if !bytes.Equal(upBody, jpegBytes) {
		t.Fatalf("upstream file bytes mismatch: got %d bytes want %d (content-type=%s)", len(upBody), len(jpegBytes), upHeaders.Get("Content-Type"))
	}
	t.Logf("upstream file GET matched %d uploaded JPEG bytes", len(upBody))

	// Gateway thumbnail must be a decodable JPEG.
	st, thumbHeaders, thumbBody := env.rawHTTP(http.MethodGet, "/api/v1/attachments/"+attID+"/thumb", env.adminToken, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("thumb GET: status=%d body=%s", st, string(thumbBody))
	}
	thumbCfg, err := jpeg.Decode(bytes.NewReader(thumbBody))
	if err != nil {
		t.Fatalf("thumb not decodable JPEG (content-type=%s, %d bytes): %v", thumbHeaders.Get("Content-Type"), len(thumbBody), err)
	}
	b := thumbCfg.Bounds()
	if b.Dx() <= 0 || b.Dy() <= 0 {
		t.Fatalf("thumb decoded with empty bounds: %v", b)
	}
	t.Logf("thumb GET ok: content-type=%s bytes=%d dims=%dx%d", thumbHeaders.Get("Content-Type"), len(thumbBody), b.Dx(), b.Dy())

	// --- Preview manifest + ticketed file stream + sensitive file rejection ---
	notePath := filepath.Join(env.h.Workspace, "preview_note.md")
	noteContent := "# 测试预览标题\n\n你好 Markdown 预览。\n"
	if err := os.WriteFile(notePath, []byte(noteContent), 0o600); err != nil {
		t.Fatalf("write preview note: %v", err)
	}
	envPath := filepath.Join(env.h.Workspace, ".env")
	if err := os.WriteFile(envPath, []byte("SECRET_KEY=dummy\n"), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	manifestBody := map[string]any{
		"target": map[string]any{
			"kind": "markdown",
			"source": map[string]any{
				"kind":         "workspace_abs_path",
				"workspace_id": wsID,
				"path":         notePath,
			},
		},
	}
	st, raw, resp := env.do(http.MethodPost, "/api/v1/preview/manifest", env.adminToken, nil, manifestBody)
	if st != http.StatusOK || resp.Code != 0 {
		t.Fatalf("preview manifest: status=%d code=%d body=%s\nlogs:\n%s", st, resp.Code, raw, env.h.Logs())
	}
	supported, _ := resp.Data["supported"].(bool)
	if !supported {
		t.Fatalf("preview manifest supported=false: %s", raw)
	}
	if kind, _ := resp.Data["kind"].(string); kind != "markdown" {
		t.Fatalf("preview manifest kind=%q, want markdown: %s", kind, raw)
	}
	artifacts, _ := resp.Data["artifacts"].(map[string]any)
	textArt, _ := artifacts["text"].(map[string]any)
	if textArt == nil {
		t.Fatalf("preview manifest missing artifacts.text: %s", raw)
	}
	ticketURL, _ := textArt["url"].(string)
	if ticketURL == "" {
		t.Fatalf("preview manifest artifacts.text.url missing: %s", raw)
	}
	t.Logf("preview manifest ok: url=%s etag=%v size=%v", ticketURL, resp.Data["etag"], resp.Data["size"])

	// Ticket URL must authenticate without a Bearer token.
	st, _, fileBody := env.rawHTTP(http.MethodGet, ticketURL, "", nil, nil)
	if st != http.StatusOK {
		t.Fatalf("preview file GET: status=%d body=%s", st, string(fileBody))
	}
	if string(fileBody) != noteContent {
		t.Fatalf("preview file body mismatch: got %q want %q", string(fileBody), noteContent)
	}

	// Range request must yield 206 partial content.
	st, rangeHeaders, rangeBody := env.rawHTTP(http.MethodGet, ticketURL, "", map[string]string{"Range": "bytes=0-3"}, nil)
	if st != http.StatusPartialContent {
		t.Fatalf("preview range GET: status=%d want 206 body=%s", st, string(rangeBody))
	}
	if len(rangeBody) != 4 || string(rangeBody) != noteContent[:4] {
		t.Fatalf("preview range body=%q, want %q", string(rangeBody), noteContent[:4])
	}
	if cr := rangeHeaders.Get("Content-Range"); cr == "" {
		t.Fatalf("preview range response missing Content-Range header")
	} else {
		t.Logf("preview range response: status=%d Content-Range=%s bytes=%q", st, cr, string(rangeBody))
	}

	// .env must be rejected by the sensitive-file blacklist and never leak content.
	secretBody := map[string]any{
		"target": map[string]any{
			"kind": "source",
			"source": map[string]any{
				"kind":         "workspace_abs_path",
				"workspace_id": wsID,
				"path":         envPath,
			},
		},
	}
	st, raw, resp = env.do(http.MethodPost, "/api/v1/preview/manifest", env.adminToken, nil, secretBody)
	if st < 400 || st >= 500 {
		t.Fatalf("preview manifest for .env: status=%d want 4xx body=%s", st, raw)
	}
	if resp.Code == 0 {
		t.Fatalf("preview manifest for .env returned code 0: %s", raw)
	}
	if bytes.Contains(raw, []byte("SECRET_KEY")) {
		t.Fatalf("preview manifest for .env leaked file content: %s", raw)
	}
	if reason, _ := resp.Details["reason"].(string); reason != "" && reason != "SENSITIVE_FILE" {
		t.Fatalf("preview .env rejection reason=%q, want SENSITIVE_FILE; body=%s", reason, raw)
	}
	t.Logf("preview .env rejected: status=%d code=%d details=%v", st, resp.Code, resp.Details)

	env.close()
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}
