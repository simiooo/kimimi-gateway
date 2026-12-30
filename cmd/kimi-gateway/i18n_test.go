package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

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
	for _, want := range []string{
		"kimimi-gateway 已启动",
		"手机连接地址  http://192.168.31.47:18800",
		"初始化码：ABCD-2345",
		"扫码链接  http://192.168.31.47:18800/connect#b=ABCD-2345",
	} {
		if !strings.Contains(zh, want) {
			t.Fatalf("zh card missing %q", want)
		}
	}
	for _, want := range []string{
		"kimimi-gateway started",
		"http://192.168.31.47:18800",
		"Bootstrap code: ABCD-2345",
		"http://192.168.31.47:18800/connect#b=ABCD-2345",
		"Health",
	} {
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

func TestStartupCardAllInterfacesAndLoopbackWarning(t *testing.T) {
	summary := httpapi.StartupSummary{
		PrimaryURL:  "http://192.168.31.47:18800",
		LoopbackURL: "http://127.0.0.1:18800",
		AllInterfaceURLs: []httpapi.InterfaceURLInfo{
			{Name: "wlan0", URL: "http://192.168.31.47:18800"},
			{Name: "eth0", URL: "http://10.0.0.8:18800"},
			{Name: "docker0", URL: "http://172.17.0.1:18800", IsVirtual: true},
		},
		NeedsBootstrap: true,
		BootstrapCode:  "ABCD-2345",
		Version:        "0.0.0-test",
	}
	var zhBuf, enBuf bytes.Buffer
	writeStartupCard(&zhBuf, summary, "cfg.yaml", langZH)
	writeStartupCard(&enBuf, summary, "cfg.yaml", langEN)
	zh, en := zhBuf.String(), enBuf.String()
	for _, want := range []string{
		"全部网络接口（共 3 个）",
		"wlan0",
		"http://192.168.31.47:18800  (推荐)",
		"docker0",
		"http://172.17.0.1:18800",
	} {
		if !strings.Contains(zh, want) {
			t.Fatalf("zh card missing %q\n%s", want, zh)
		}
	}
	for _, want := range []string{
		"All network interfaces (3)",
		"wlan0",
		"http://192.168.31.47:18800 (recommended)",
		"docker0",
	} {
		if !strings.Contains(en, want) {
			t.Fatalf("en card missing %q\n%s", want, en)
		}
	}
	if strings.Contains(zh, "手机连不上") || strings.Contains(en, "phones cannot connect") {
		t.Fatal("wildcard startup card must not show loopback-only warning")
	}

	loopSummary := summary
	loopSummary.PrimaryURL = "http://127.0.0.1:18800"
	loopSummary.LoopbackOnly = true
	zhBuf.Reset()
	enBuf.Reset()
	writeStartupCard(&zhBuf, loopSummary, "cfg.yaml", langZH)
	writeStartupCard(&enBuf, loopSummary, "cfg.yaml", langEN)
	zh, en = zhBuf.String(), enBuf.String()
	for _, want := range []string{"注意：当前仅监听 127.0.0.1，手机连不上", "listen_addr 改为 \"0.0.0.0:18800\"", "/connect#b=ABCD-2345", "docker0"} {
		if !strings.Contains(zh, want) {
			t.Fatalf("zh loopback card missing %q\n%s", want, zh)
		}
	}
	for _, want := range []string{"WARNING: listening on 127.0.0.1 only; phones cannot connect", "server.listen_addr", "/connect#b=ABCD-2345", "docker0"} {
		if !strings.Contains(en, want) {
			t.Fatalf("en loopback card missing %q\n%s", want, en)
		}
	}
	if strings.ContainsAny(zh, "█▀▄") || strings.ContainsAny(en, "█▀▄") {
		t.Fatal("loopback-only startup card must not render a QR code")
	}
}

func TestPairCardScanLinkIsHTTPConnectFragment(t *testing.T) {
	res := &pairResult{
		PairURL:      "kimiapp://invite?url=http%3A%2F%2F192.168.31.47%3A18800&code=INV-CODE-1",
		Code:         "INV-CODE-1",
		BaseURL:      "http://192.168.31.47:18800/",
		MaxUses:      1,
		ExpiresAtMs:  time.Now().Add(15 * time.Minute).UnixMilli(),
		LoopbackOnly: false,
	}
	var zhBuf, enBuf bytes.Buffer
	writePairCard(&zhBuf, res, 15*time.Minute, langZH)
	writePairCard(&enBuf, res, 15*time.Minute, langEN)
	zh, en := zhBuf.String(), enBuf.String()
	if !strings.Contains(zh, "扫码链接  http://192.168.31.47:18800/connect#i=INV-CODE-1") {
		t.Fatalf("zh pair card missing scan link:\n%s", zh)
	}
	if !strings.Contains(en, "http://192.168.31.47:18800/connect#i=INV-CODE-1") {
		t.Fatalf("en pair card missing scan link:\n%s", en)
	}
	if !strings.Contains(zh, "kimiapp://invite?") || !strings.Contains(en, "kimiapp://invite?") {
		t.Fatal("pair card must keep the kimiapp://invite deep link")
	}
	if !strings.ContainsAny(zh, "█▀▄") || !strings.ContainsAny(en, "█▀▄") {
		t.Fatal("pair card missing QR code")
	}
}
