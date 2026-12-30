package integration

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestAuthSQLRepoAgainstStoreMigrations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "gwdata")
	cfg := store.Config{Driver: "sqlite", DataDir: dataDir, MaxOpenConns: 1}
	s, err := store.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := store.RunMigrations(ctx, s); err != nil {
		t.Fatalf("RunMigrations first: %v", err)
	}
	if err := store.RunMigrations(ctx, s); err != nil {
		t.Fatalf("RunMigrations second (idempotent): %v", err)
	}

	repo := auth.NewSQLRepository(s.Bun())
	ts, err := auth.NewTokenService(bytes.Repeat([]byte("integration-secret-key-32"), 2))
	if err != nil {
		t.Fatalf("NewTokenService: %v", err)
	}
	clock := time.Now()
	svc := auth.NewService(repo, ts, auth.WithPasswordParams(auth.TestParams), auth.WithDataDir(dataDir), auth.WithClock(func() time.Time { return clock }))

	created, err := svc.EnsureBootstrap(ctx, dataDir)
	if err != nil || !created {
		t.Fatalf("EnsureBootstrap: created=%v err=%v", created, err)
	}
	rawToken, err := os.ReadFile(filepath.Join(dataDir, auth.BootstrapTokenFilename))
	if err != nil {
		t.Fatalf("read bootstrap token file: %v", err)
	}
	bootSess, err := svc.Bootstrap(ctx, string(bytes.TrimSpace(rawToken)), "admin", "admin-pass-123", "ct-test")
	if err != nil {
		t.Fatalf("Bootstrap with real users table: %v", err)
	}
	if bootSess.User.SystemRole != string(tenancy.SystemRoleAdmin) {
		t.Fatalf("expected admin role, got %+v", bootSess.User)
	}
	if _, err := os.Stat(filepath.Join(dataDir, auth.BootstrapTokenFilename)); !os.IsNotExist(err) {
		t.Fatalf("bootstrap token file should be removed after use, stat err=%v", err)
	}
	if _, err := svc.Bootstrap(ctx, "anything", "admin2", "pass-12345", "dev2"); err == nil {
		t.Fatal("second bootstrap must fail once an admin exists")
	}

	// Real refresh rotation + reuse detection against real refresh_tokens table.
	loginSess, err := svc.Login(ctx, "admin", "admin-pass-123", "phone-a", "127.0.0.1")
	if err != nil {
		t.Fatalf("Login exact username: %v", err)
	}
	rotated, err := svc.Refresh(ctx, loginSess.RefreshToken)
	if err != nil {
		t.Fatalf("Refresh rotate: %v", err)
	}
	// Within the 60s idempotent replay grace window the old token returns the same session.
	if replayed, rerr := svc.Refresh(ctx, loginSess.RefreshToken); rerr != nil || replayed.RefreshToken != rotated.RefreshToken {
		t.Fatalf("within-grace replay should return the same session: replayed=%+v err=%v", replayed, rerr)
	}
	// Beyond the grace window the same replay is treated as reuse and rejected.
	clock = clock.Add(auth.DefaultRefreshGraceWindow + time.Second)
	if _, err := svc.Refresh(ctx, loginSess.RefreshToken); err == nil {
		t.Fatal("replaying rotated refresh token beyond grace must be rejected")
	}
	if _, err := svc.Refresh(ctx, rotated.RefreshToken); err == nil {
		t.Fatal("reuse detection must revoke the rotated replacement token as well")
	}

	// Invite with project grant -> project_members row must be readable by SQLACLStore.
	adminP := tenancy.Principal{UserID: bootSess.User.UserID, SystemRole: tenancy.SystemRoleAdmin}
	_, plainCode, _, err := svc.CreateInvite(ctx, adminP, "member", `[{"workspace_id":"ws_alpha","role":"editor"}]`, 1, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	regSess, err := svc.RegisterWithInvite(ctx, plainCode, "bob", "bob-pass-1234", "phone-b")
	if err != nil {
		t.Fatalf("RegisterWithInvite against real invite_codes/project_members: %v", err)
	}
	if _, err := svc.RegisterWithInvite(ctx, plainCode, "carol", "carol-pass-123", "phone-c"); err == nil {
		t.Fatal("max_uses=1 invite must not allow second registration")
	}

	aclStore := store.NewSQLACLStore(s.Bun())
	role, found, err := aclStore.ProjectMembership(ctx, "ws_alpha", regSess.User.UserID)
	if err != nil || !found || role != tenancy.RoleEditor {
		t.Fatalf("expected bob to be editor in project_members (found=%v role=%s err=%v)", found, role, err)
	}
	_, found, err = aclStore.ProjectMembership(ctx, "ws_unclaimed", regSess.User.UserID)
	if err != nil || found {
		t.Fatalf("unclaimed workspace must have found=false (found=%v err=%v)", found, err)
	}

	// Close and reopen DB file to prove persistent durability through migrations.
	if err := s.Close(); err != nil {
		t.Fatalf("close first store handle: %v", err)
	}
	s2, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dataDir, MaxOpenConns: 1})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer s2.Close()
	if err := store.RunMigrations(ctx, s2); err != nil {
		t.Fatalf("RunMigrations after reopen: %v", err)
	}
	svc2 := auth.NewService(auth.NewSQLRepository(s2.Bun()), ts, auth.WithPasswordParams(auth.TestParams))
	if _, err := svc2.Login(ctx, "bob", "bob-pass-1234", "phone-b2", "127.0.0.1"); err != nil {
		t.Fatalf("login after reopen: %v", err)
	}
}
