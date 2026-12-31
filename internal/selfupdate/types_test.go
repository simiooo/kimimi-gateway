package selfupdate

import "testing"

func TestCompareVersions(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"0.2.0-alpha.2", "0.2.0-alpha.10", -1},
		{"0.2.0-alpha.10", "0.2.0-alpha.12", -1},
		{"0.2.0-alpha.12", "0.2.0", -1},
		{"0.2.0", "0.2.0", 0},
		{"v0.2.0-alpha.12", "0.2.0-alpha.12", 0},
		{"0.2.0-alpha.12+build1", "0.2.0-alpha.12+build2", 0},
		{"0.3.0-alpha.1", "0.2.9", 1},
		{"0.2.0-alpha.1", "0.2.0-alpha.1.1", -1},
	}
	for _, tc := range cases {
		got := CompareVersions(tc.a, tc.b)
		if (got < 0 && tc.want >= 0) || (got > 0 && tc.want <= 0) || (got == 0 && tc.want != 0) {
			t.Errorf("CompareVersions(%q, %q) = %d, want sign %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestValidVersion(t *testing.T) {
	for _, ok := range []string{"0.2.0-alpha.12", "v1.2.3", "0.1.0-dev"} {
		if !validVersion(ok) {
			t.Errorf("expected valid: %s", ok)
		}
	}
	for _, bad := range []string{"../evil", "1.2/../../x", "", "dev", "1.2", "1.2.3.4"} {
		if validVersion(bad) {
			t.Errorf("expected invalid: %s", bad)
		}
	}
}
