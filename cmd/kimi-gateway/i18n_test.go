package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/httpapi"
)

func TestResolveCLILangPriority(t *testing.T) {
	t.Setenv("KIMI_GATEWAY_LANG", "")
	t.Setenv("LC_ALL", "")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANG", "en_US.UTF-8")
	if got := resolveCLILang(""); got != langEN {
		t.Fatalf("default lang = %q want en", got)
	}
	t.Setenv("LANG", "zh_CN.UTF-8")
	if got := resolveCLILang(""); got != langZH {
		t.Fatalf("LANG zh resolved %q", got)
	}
	t.Setenv("KIMI_GATEWAY_LANG", "en")
	if got := resolveCLILang(""); got != langEN {
		t.Fatalf("env lang should override LANG: %q", got)
	}
	if got := resolveCLILang("zh-CN"); got != langZH {
		t.Fatalf("explicit flag should win: %q", got)
	}
	t.Setenv("KIMI_GATEWAY_LANG", "")
	t.Setenv("LC_ALL", "C.UTF-8")
	t.Setenv("LANG", "zh_CN.UTF-8")
	if got := resolveCLILang(""); got != langZH {
		t.Fatalf("LC_ALL=C.UTF-8 should fall through to LANG zh: %q", got)
	}
	if preScanLangArg([]string{"--url", "x", "--lang=zh"}) != "zh" {
		t.Fatal("preScanLangArg failed")
	}
}

func TestStartupCardsBothLanguages(t *testing.T) {
	summary := httpapi.StartupSummary{
		PrimaryURL:     "http://192.168.31.47:18800",
		LoopbackURL:    "http://127.0.0.1:18800",
		NeedsBootstrap: true,
		BootstrapCode:  "ABCD-2345",
		Version:        "0.0.0-test",
	}
	var zhBuf, enBuf bytes.Buffer
	writeStartupCard(&zhBuf, summary, "cfg.yaml", langZH)
	writeStartupCard(&enBuf, summary, "cfg.yaml", langEN)
	zh, en := zhBuf.String(), enBuf.String()
	for _, want := range []string{"kimimi-gateway 已启动", "手机连接地址  http://192.168.31.47:18800", "初始化码：ABCD-2345"} {
		if !strings.Contains(zh, want) {
			t.Fatalf("zh card missing %q", want)
		}
	}
	for _, want := range []string{"kimimi-gateway started", "http://192.168.31.47:18800", "Bootstrap code: ABCD-2345", "Health"} {
		if !strings.Contains(en, want) {
			t.Fatalf("en card missing %q", want)
		}
	}
	if strings.Contains(en, "手机连接地址") || strings.Contains(en, "初始化码：") {
		t.Fatal("en card leaked Chinese labels")
	}
	if !strings.ContainsAny(zh, "█▀▄") || !strings.ContainsAny(en, "█▀▄") {
		t.Fatal("both cards should include QR")
	}
}

func TestCreateAdminAndPairCLILanguages(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	var out, errBuf bytes.Buffer
	code := runCreateAdminCLI(ctx, []string{"--data-dir", dir, "--username", "admin", "--password", "strong-pass-123", "--lang", "zh"}, nil, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "已创建管理员") {
		t.Fatalf("zh create-admin failed code=%d out=%s err=%s", code, out.String(), errBuf.String())
	}
	if strings.Contains(out.String(), "strong-pass-123") {
		t.Fatal("password leaked")
	}

	out.Reset()
	errBuf.Reset()
	code = runPairCLI(ctx, []string{"--data-dir", dir, "--url", "http://192.168.31.47:18800", "--ttl", "10m", "--max-uses", "2", "--lang", "en"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("en pair failed: %s", errBuf.String())
	}
	text := out.String()
	for _, want := range []string{"phone pairing invite", "Invite link", "10m", "2 uses", "Scan to pair"} {
		if !strings.Contains(text, want) {
			t.Fatalf("en pair card missing %q", want)
		}
	}

	out.Reset()
	errBuf.Reset()
	code = runPairCLI(ctx, []string{"--data-dir", dir, "--url", "http://192.168.31.47:18800", "--lang", "zh", "--json"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("json pair failed: %s", errBuf.String())
	}
	var parsed map[string]any
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil || parsed["pair_url"] == nil {
		t.Fatalf("json output broken: %v", err)
	}
}
