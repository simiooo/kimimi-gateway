package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestCreateAdminIdempotentAndConflict(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	var out, errBuf bytes.Buffer
	code := runCreateAdminCLI(ctx, []string{"--data-dir", dir, "--username", "rootadmin", "--password", "very-strong-pass-1"}, nil, &out, &errBuf)
	if code != 0 {
		t.Fatalf("create-admin exit=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "created admin user") || strings.Contains(out.String(), "very-strong-pass-1") {
		t.Fatalf("unexpected create-admin output: %q", out.String())
	}

	// Repeating for the same admin username is idempotent.
	out.Reset()
	errBuf.Reset()
	code = runCreateAdminCLI(ctx, []string{"--data-dir", dir, "--username", "rootadmin", "--password", "very-strong-pass-1"}, nil, &out, &errBuf)
	if code != 0 {
		t.Fatalf("repeat create-admin exit=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "admin user already exists") {
		t.Fatalf("expected idempotent output, got %q", out.String())
	}

	// A non-admin user with the same username must be rejected.
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, MaxOpenConns: 1})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	repo := auth.NewSQLRepository(st.Bun())
	hash, _ := auth.HashPassword("member-pass-123", auth.TestParams)
	nowMs := time.Now().UnixMilli()
	if err := repo.CreateUser(ctx, &auth.User{
		UserID: "user_member_1", Username: "normaluser", PasswordHash: hash,
		SystemRole: tenancy.SystemRoleMember, CreatedAtMs: nowMs, UpdatedAtMs: nowMs,
	}); err != nil {
		t.Fatalf("seed member user: %v", err)
	}
	out.Reset()
	errBuf.Reset()
	code = runCreateAdminCLI(ctx, []string{"--data-dir", dir, "--username", "normaluser", "--password", "very-strong-pass-1"}, nil, &out, &errBuf)
	if code == 0 {
		t.Fatalf("expected conflict exit code, stdout=%s", out.String())
	}
	if !strings.Contains(errBuf.String(), "already exists") {
		t.Fatalf("unexpected conflict stderr: %q", errBuf.String())
	}

	// Password via environment variable avoids argv exposure.
	t.Setenv("KIMI_GATEWAY_ADMIN_PASSWORD", "env-strong-pass-2")
	res, err := createAdmin(ctx, createAdminOptions{DataDir: dir, Username: "envadmin"}, nil)
	if err != nil {
		t.Fatalf("createAdmin via env: %v", err)
	}
	if res.AlreadyExisted || res.UserID == "" {
		t.Fatalf("unexpected env admin result: %+v", res)
	}
}

func TestPairCreatesClientCompatibleInviteLink(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if _, err := createAdmin(ctx, createAdminOptions{DataDir: dir, Username: "admin", Password: "strong-pass-123"}, nil); err != nil {
		t.Fatalf("create admin: %v", err)
	}

	var out, errBuf bytes.Buffer
	code := runPairCLI(ctx, []string{"--data-dir", dir, "--url", "http://192.168.31.47:18800"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("pair exit=%d stderr=%s", code, errBuf.String())
	}
	var res pairResult
	if err := json.Unmarshal(out.Bytes(), &res); err != nil {
		t.Fatalf("pair output not JSON: %v raw=%s", err, out.String())
	}
	if res.PairURL == "" || res.Code == "" {
		t.Fatalf("pair missing url/code: %+v", res)
	}
	if !strings.HasPrefix(res.PairURL, "kimiapp://invite?") {
		t.Fatalf("unexpected pair_url scheme: %q", res.PairURL)
	}
	u, err := url.Parse(res.PairURL)
	if err != nil {
		t.Fatalf("parse pair_url: %v", err)
	}
	q := u.Query()
	if q.Get("code") != res.Code {
		t.Fatalf("code query mismatch: %q vs %q", q.Get("code"), res.Code)
	}
	if q.Get("url") != "http://192.168.31.47:18800" {
		t.Fatalf("url query mismatch: %q", q.Get("url"))
	}
	if res.ExpiresAtMs <= time.Now().UnixMilli() {
		t.Fatalf("invite expiry not in future: %d", res.ExpiresAtMs)
	}

	// Default URL derives from the configured listen address.
	resDefault, err := createPairInvite(ctx, pairOptions{DataDir: dir})
	if err != nil {
		t.Fatalf("createPairInvite default url: %v", err)
	}
	if resDefault.BaseURL != "http://127.0.0.1:18800" {
		t.Fatalf("default base URL = %q", resDefault.BaseURL)
	}
	u2, _ := url.Parse(resDefault.PairURL)
	if u2.Query().Get("url") != resDefault.BaseURL {
		t.Fatalf("default url param = %q", u2.Query().Get("url"))
	}
	if strings.Contains(out.String(), "strong-pass-123") {
		t.Fatal("pair output leaked admin password")
	}
}

func TestPairWithoutAdminFails(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if _, err := createPairInvite(ctx, pairOptions{DataDir: dir}); err == nil {
		t.Fatal("expected error when no admin user exists")
	}
}
