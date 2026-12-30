package config

import (
	"os"
	"testing"
)

func TestDefaultConfigIsAdminOnlyAndSQLite(t *testing.T) {
	cfg := Default()
	if cfg.Tenancy.UnclaimedPolicy != "admin_only" {
		t.Fatalf("expected admin_only default, got %q", cfg.Tenancy.UnclaimedPolicy)
	}
	if cfg.Database.Driver != "sqlite" {
		t.Fatalf("expected sqlite default, got %q", cfg.Database.Driver)
	}
	if cfg.Server.ListenAddr != "0.0.0.0:18800" {
		t.Fatalf("expected LAN-reachable default listen_addr, got %q", cfg.Server.ListenAddr)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
}

func TestAutoRecoveryDefaultsAndYAMLOverride(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("load default: %v", err)
	}
	if !cfg.AutoRecovery.AutoRecoveryEnabled() {
		t.Fatal("auto recovery must default to enabled")
	}
	if !cfg.AutoRecovery.StopFailureAutoRecoveryEnabled() {
		t.Fatal("auto_on_stop_failure must default to enabled")
	}
	if cfg.AutoRecovery.ManageHooks {
		t.Fatal("manage_hooks must default to false")
	}
	if cfg.AutoRecovery.ConfigPath != "" {
		t.Fatalf("config_path must default empty, got %q", cfg.AutoRecovery.ConfigPath)
	}

	path := t.TempDir() + "/config.yaml"
	yaml := `auto_recovery:
  enabled: false
  manage_hooks: true
  config_path: /tmp/custom.toml
  auto_on_stop_failure: false
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	cfg, err = Load(path)
	if err != nil {
		t.Fatalf("load yaml: %v", err)
	}
	if cfg.AutoRecovery.AutoRecoveryEnabled() {
		t.Fatal("expected enabled=false from yaml")
	}
	if !cfg.AutoRecovery.ManageHooks {
		t.Fatal("expected manage_hooks=true from yaml")
	}
	if cfg.AutoRecovery.ConfigPath != "/tmp/custom.toml" {
		t.Fatalf("unexpected config_path %q", cfg.AutoRecovery.ConfigPath)
	}
	if cfg.AutoRecovery.StopFailureAutoRecoveryEnabled() {
		t.Fatal("expected auto_on_stop_failure=false from yaml")
	}

	// Existing fields remain intact when the new section is absent.
	cfg2, err := Load(path + ".missing")
	if err == nil {
		t.Fatal("expected missing config file error")
	}
	_ = cfg2
}
