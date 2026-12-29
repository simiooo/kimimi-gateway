package config

import "testing"

func TestDefaultConfigIsAdminOnlyAndSQLite(t *testing.T) {
	cfg := Default()
	if cfg.Tenancy.UnclaimedPolicy != "admin_only" {
		t.Fatalf("expected admin_only default, got %q", cfg.Tenancy.UnclaimedPolicy)
	}
	if cfg.Database.Driver != "sqlite" {
		t.Fatalf("expected sqlite default, got %q", cfg.Database.Driver)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
}
