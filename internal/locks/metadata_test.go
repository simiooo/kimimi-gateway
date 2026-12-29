package locks

import (
	"testing"
)

func TestCheckVersionTable(t *testing.T) {
	cases := []struct {
		name           string
		expected       int64
		current        int64
		currentValue   string
		newValue       string
		wantApplied    bool
		wantErr        bool
		wantCurrentVer int64
	}{
		{"match", 3, 3, "old", "new", false, false, 0},
		{"stale but same target", 2, 3, "new", "new", true, false, 0},
		{"stale conflict", 2, 3, "other", "new", false, true, 3},
		{"same version and same value", 3, 3, "same", "same", true, false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applied, err := CheckVersion(tc.expected, tc.current, tc.currentValue, tc.newValue)
			if applied != tc.wantApplied {
				t.Fatalf("applied=%v want %v", applied, tc.wantApplied)
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected conflict error")
				}
				if err.CurrentVersion != tc.wantCurrentVer || err.ExpectedVersion != tc.expected {
					t.Fatalf("unexpected conflict fields: %+v", err)
				}
				if err.GatewayCode() != 42005 || err.HTTPStatus() != 409 || err.Reason() != "METADATA_CONFLICT" {
					t.Fatalf("unexpected mapping: %d %d %s", err.GatewayCode(), err.HTTPStatus(), err.Reason())
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestCheckMetadataChange(t *testing.T) {
	r := NewMetadataRegistry()
	if err := r.CheckMetadataChange("session", "s1", "title", 4, 4); err != nil {
		t.Fatalf("matching rev should return nil, got %v", err)
	}
	err := r.CheckMetadataChange("session", "s1", "title", 4, 5)
	if err == nil {
		t.Fatal("expected conflict")
	}
	if err.EntityKind != "session" || err.EntityID != "s1" || err.Field != "title" ||
		err.ExpectedVersion != 4 || err.CurrentVersion != 5 {
		t.Fatalf("unexpected conflict fields: %+v", err)
	}
	var coded CodedError = err
	if coded.GatewayCode() != 42005 {
		t.Fatalf("unexpected coded interface: %d", coded.GatewayCode())
	}
	if err.GatewayCode() != 42005 || err.HTTPStatus() != 409 {
		t.Fatalf("unexpected mapping: %d %d", err.GatewayCode(), err.HTTPStatus())
	}
}

func TestCheckMetadataChangeDetailed(t *testing.T) {
	r := NewMetadataRegistry()
	if err := r.CheckMetadataChangeDetailed("session", "s1", "title", 2, 3, "新标题", "新标题", "u1"); err != nil {
		t.Fatalf("same target value should be idempotent, got %v", err)
	}
	err := r.CheckMetadataChangeDetailed("session", "s1", "title", 2, 3, "当前标题", "我的标题", "王五")
	if err == nil {
		t.Fatal("expected conflict")
	}
	if err.UpdatedBy != "王五" || err.CurrentVersion != 3 || err.ExpectedVersion != 2 ||
		err.CurrentValue != "当前标题" || err.RequestedValue != "我的标题" {
		t.Fatalf("unexpected detailed conflict: %+v", err)
	}
}

func TestManagerMetadataDelegation(t *testing.T) {
	m := NewManager()
	defer m.Close()
	if err := m.CheckMetadataChange("session", "s1", "title", 1, 1); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := m.CheckMetadataChange("session", "s1", "title", 1, 2); err == nil {
		t.Fatal("expected conflict from manager delegation")
	}
	if err := m.CheckMetadataChangeDetailed("session", "s1", "title", 1, 2, "新", "新", "u1"); err != nil {
		t.Fatalf("detailed idempotent check failed: %v", err)
	}
}
