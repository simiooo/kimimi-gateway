package instancename

import (
	"fmt"
	"os"
	"os/user"
	"regexp"
	"strings"
	"testing"
)

var namePattern = regexp.MustCompile(`^[^·]+·[0-9A-F]{4}$`)

func TestDisplayNameDeterministic(t *testing.T) {
	const id = "gw-7f3a9c1e-42"
	want := DisplayName(id)
	for i := 0; i < 100; i++ {
		if got := DisplayName(id); got != want {
			t.Fatalf("iteration %d: got %q, want %q", i, got, want)
		}
	}
}

func TestDisplayNameEmptyID(t *testing.T) {
	got := DisplayName("")
	if got == "" {
		t.Fatal("empty instance ID produced empty name")
	}
	if !namePattern.MatchString(got) {
		t.Fatalf("unexpected format for empty ID: %q", got)
	}
	if DisplayName("") != got {
		t.Fatal("empty ID name is not deterministic")
	}
}

func TestDisplayNameDoesNotLeakHostInfo(t *testing.T) {
	host, err := os.Hostname()
	if err != nil {
		t.Fatalf("os.Hostname: %v", err)
	}
	var username string
	if u, uerr := user.Current(); uerr == nil {
		username = u.Username
		if base := u.Username; strings.Contains(base, "\\") {
			username = base[strings.LastIndex(base, "\\")+1:]
		}
	}
	ids := []string{"", "abc", "12345678-1234-1234-1234-1234567890ab"}
	for i := 0; i < 50; i++ {
		ids = append(ids, fmt.Sprintf("instance-%d", i))
	}
	for _, id := range ids {
		for _, en := range []bool{false, true} {
			name := DisplayNameForLang(id, en)
			if host != "" && strings.Contains(strings.ToLower(name), strings.ToLower(host)) {
				t.Fatalf("name %q leaks hostname %q", name, host)
			}
			if username != "" && strings.Contains(strings.ToLower(name), strings.ToLower(username)) {
				t.Fatalf("name %q leaks username %q", name, username)
			}
		}
	}
}

func TestDisplayNameVariety(t *testing.T) {
	seen := make(map[string]struct{}, 200)
	for i := 0; i < 200; i++ {
		id := fmt.Sprintf("instance-%d-%08x", i, i*2654435761)
		name := DisplayName(id)
		if !namePattern.MatchString(name) {
			t.Fatalf("name %q does not match format", name)
		}
		if !strings.Contains(name, "·") {
			t.Fatalf("name %q missing separator", name)
		}
		seen[name] = struct{}{}
	}
	if len(seen) < 180 {
		t.Fatalf("expected at least 180 distinct names, got %d", len(seen))
	}
}

func TestDisplayNameForLangEnglish(t *testing.T) {
	name := DisplayNameForLang("instance-en", true)
	if !namePattern.MatchString(name) {
		t.Fatalf("unexpected English format: %q", name)
	}
	if name != DisplayNameForLang("instance-en", true) {
		t.Fatal("English name is not deterministic")
	}
	if DisplayNameForLang("instance-en", false) != DisplayName("instance-en") {
		t.Fatal("DisplayNameForLang(en=false) must match DisplayName")
	}
}
