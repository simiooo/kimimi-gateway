package tenancy

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type pathFixture struct {
	base     string
	root     string // allowed parent root (real path)
	userRoot string // authorized user project dir (real path)
	outside  string // outside any whitelist
	evil     string // sibling prefix of root: base/proj_evil
	sibling2 string // sibling prefix of root: base/proj2
}

func newPathFixture(t *testing.T) pathFixture {
	t.Helper()
	base := t.TempDir()
	root := filepath.Join(base, "proj")
	userRoot := filepath.Join(base, "userproj")
	outside := filepath.Join(base, "outside")
	evil := filepath.Join(base, "proj_evil")
	sibling2 := filepath.Join(base, "proj2")
	for _, dir := range []string{
		root,
		filepath.Join(root, "sub"),
		filepath.Join(root, "中文 目录", "子目录"),
		filepath.Join(userRoot, "app"),
		outside,
		filepath.Join(outside, "secret"),
		evil,
		filepath.Join(evil, "child"),
		sibling2,
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	realRoot, err := canonicalizePath(root)
	if err != nil {
		t.Fatalf("canonicalize root: %v", err)
	}
	realUser, err := canonicalizePath(userRoot)
	if err != nil {
		t.Fatalf("canonicalize user root: %v", err)
	}
	realOutside, err := canonicalizePath(outside)
	if err != nil {
		t.Fatalf("canonicalize outside: %v", err)
	}
	realEvil, err := canonicalizePath(evil)
	if err != nil {
		t.Fatalf("canonicalize evil: %v", err)
	}
	realSibling2, err := canonicalizePath(sibling2)
	if err != nil {
		t.Fatalf("canonicalize sibling2: %v", err)
	}
	return pathFixture{
		base:     base,
		root:     realRoot,
		userRoot: realUser,
		outside:  realOutside,
		evil:     realEvil,
		sibling2: realSibling2,
	}
}

func mustPathPolicy(t *testing.T, roots ...string) *PathPolicy {
	t.Helper()
	p, err := NewPathPolicy(roots)
	if err != nil {
		t.Fatalf("NewPathPolicy(%v): %v", roots, err)
	}
	return p
}

func assertPathForbidden(t *testing.T, err error, wantReason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected PathForbiddenError(%s), got nil", wantReason)
	}
	var pfe *PathForbiddenError
	if !errors.As(err, &pfe) {
		t.Fatalf("err=%v (%T) is not *PathForbiddenError", err, err)
	}
	if pfe.Code != CodePathForbidden {
		t.Fatalf("PathForbiddenError.Code=%d want %d", pfe.Code, CodePathForbidden)
	}
	if pfe.GatewayCode() != CodePathForbidden {
		t.Fatalf("GatewayCode=%d want %d", pfe.GatewayCode(), CodePathForbidden)
	}
	if pfe.Reason != wantReason {
		t.Fatalf("PathForbiddenError.Reason=%q want %q (err=%v)", pfe.Reason, wantReason, err)
	}
	if got, want := pfe.Error(), "tenancy: path forbidden ("+wantReason+")"; got != want {
		t.Fatalf("error message=%q want %q (must not leak whitelist paths)", got, want)
	}
}

func TestNewPathPolicyValidationAndNormalization(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	realRoot, err := canonicalizePath(root)
	if err != nil {
		t.Fatal(err)
	}

	p, err := NewPathPolicy(nil)
	if err != nil || p == nil || len(p.AllowedParentRoots) != 0 {
		t.Fatalf("empty roots: p=%+v err=%v", p, err)
	}

	// Duplicates, trailing separator and ".." must normalize to one entry.
	p, err = NewPathPolicy([]string{root, root + string(filepath.Separator), filepath.Join(root, "sub", "..")})
	if err != nil {
		t.Fatalf("dedup roots err=%v", err)
	}
	if len(p.AllowedParentRoots) != 1 || p.AllowedParentRoots[0] != realRoot {
		t.Fatalf("normalized roots=%v want [%s]", p.AllowedParentRoots, realRoot)
	}

	// Existing symlink root resolves to its target.
	linkRoot := filepath.Join(base, "root-link")
	if err := os.Symlink(root, linkRoot); err != nil {
		t.Fatal(err)
	}
	p, err = NewPathPolicy([]string{linkRoot})
	if err != nil || len(p.AllowedParentRoots) != 1 || p.AllowedParentRoots[0] != realRoot {
		t.Fatalf("symlink root normalized=%v err=%v want [%s]", p.AllowedParentRoots, err, realRoot)
	}

	// Nonexistent absolute root is kept clean (used for mkdir targets).
	future := filepath.Join(base, "future", "root") + string(filepath.Separator)
	p, err = NewPathPolicy([]string{future})
	if err != nil || len(p.AllowedParentRoots) != 1 || p.AllowedParentRoots[0] != filepath.Join(base, "future", "root") {
		t.Fatalf("future root normalized=%v err=%v", p.AllowedParentRoots, err)
	}

	// Root "/" is accepted.
	if p, err = NewPathPolicy([]string{string(filepath.Separator)}); err != nil || p.AllowedParentRoots[0] != string(filepath.Separator) {
		t.Fatalf("root slash policy=%+v err=%v", p, err)
	}

	for _, bad := range []string{"", "   ", "relative/path", "./foo", "foo/bar"} {
		if _, err := NewPathPolicy([]string{bad}); err == nil {
			t.Errorf("NewPathPolicy(%q) expected error", bad)
		}
	}
	// A dangling symlink as root must be rejected.
	dangling := filepath.Join(base, "dangling-root")
	if err := os.Symlink(filepath.Join(base, "does-not-exist"), dangling); err != nil {
		t.Fatal(err)
	}
	if _, err := NewPathPolicy([]string{dangling}); err == nil {
		t.Errorf("dangling symlink root expected error")
	}
}

func TestPathBoundarySiblingPrefixAttacks(t *testing.T) {
	fx := newPathFixture(t)
	policy := mustPathPolicy(t, fx.root)
	ctx := context.Background()
	member := Principal{UserID: "alice", SystemRole: SystemRoleMember}

	allowedPaths := []string{
		fx.root,
		filepath.Join(fx.root, "sub"),
	}
	for _, p := range allowedPaths {
		resolved, err := policy.ResolveWithinRoot(p)
		if err != nil {
			t.Fatalf("ResolveWithinRoot(%q) err=%v want allowed", p, err)
		}
		if resolved != p {
			t.Fatalf("ResolveWithinRoot(%q)=%q want same", p, resolved)
		}
		browse, err := policy.CheckBrowse(ctx, member, nil, p)
		if err != nil || browse != p {
			t.Fatalf("CheckBrowse(%q)=%q err=%v", p, browse, err)
		}
	}

	// Sibling-prefix attacks must never match via bare strings.HasPrefix.
	siblingPaths := []string{
		fx.evil,
		filepath.Join(fx.evil, "child"),
		fx.sibling2,
		fx.root + "_evil",
		fx.root + "2",
	}
	for _, p := range siblingPaths {
		if _, err := policy.ResolveWithinRoot(p); err == nil {
			t.Errorf("ResolveWithinRoot(%q) allowed sibling prefix attack", p)
		} else {
			assertPathForbidden(t, err, "outside_allowed_roots")
		}
		if _, err := policy.CheckBrowse(ctx, member, nil, p); err == nil {
			t.Errorf("CheckBrowse(%q) allowed sibling prefix attack", p)
		} else {
			assertPathForbidden(t, err, "outside_allowed_roots")
		}
		if _, err := policy.CheckMkdir(ctx, member, p); err == nil {
			t.Errorf("CheckMkdir(%q) allowed sibling prefix attack", p)
		} else {
			assertPathForbidden(t, err, "outside_allowed_roots")
		}
		if err := policy.CheckSuggestRoots(ctx, member, nil, []string{p}); err == nil {
			t.Errorf("CheckSuggestRoots(%q) allowed sibling prefix attack", p)
		} else {
			assertPathForbidden(t, err, "outside_allowed_roots")
		}
	}
}

func TestCheckBrowsePolicyMatrix(t *testing.T) {
	fx := newPathFixture(t)
	policy := mustPathPolicy(t, fx.root)
	ctx := context.Background()
	member := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}
	userRoots := []string{fx.userRoot, "", "relative-ignored"}

	// Symlink inside root escaping to outside.
	escapeLink := filepath.Join(fx.root, "escape-link")
	if err := os.Symlink(fx.outside, escapeLink); err != nil {
		t.Fatal(err)
	}
	// Symlink inside root pointing to another directory inside root.
	insideLink := filepath.Join(fx.root, "inside-link")
	if err := os.Symlink(filepath.Join(fx.root, "sub"), insideLink); err != nil {
		t.Fatal(err)
	}
	// Dangling symlink inside root.
	dangling := filepath.Join(fx.root, "dangling")
	if err := os.Symlink(filepath.Join(fx.outside, "nope"), dangling); err != nil {
		t.Fatal(err)
	}
	// Regular file used as a path prefix component.
	regular := filepath.Join(fx.root, "regular-file")
	if err := os.WriteFile(regular, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		actor      Principal
		userRoots  []string
		raw        string
		want       string
		wantForbid string
	}{
		{
			name:      "normal subdirectory allowed",
			actor:     member,
			userRoots: userRoots,
			raw:       filepath.Join(fx.root, "sub"),
			want:      filepath.Join(fx.root, "sub"),
		},
		{
			name:      "root itself allowed",
			actor:     member,
			userRoots: userRoots,
			raw:       fx.root,
			want:      fx.root,
		},
		{
			name:      "chinese and space directory allowed",
			actor:     member,
			userRoots: userRoots,
			raw:       filepath.Join(fx.root, "中文 目录", "子目录"),
			want:      filepath.Join(fx.root, "中文 目录", "子目录"),
		},
		{
			name:      "user authorized project root allowed",
			actor:     member,
			userRoots: userRoots,
			raw:       filepath.Join(fx.userRoot, "app"),
			want:      filepath.Join(fx.userRoot, "app"),
		},
		{
			name:      "symlink staying inside root resolves",
			actor:     member,
			userRoots: userRoots,
			raw:       insideLink,
			want:      filepath.Join(fx.root, "sub"),
		},
		{
			name:      "nonexistent nested path under root resolves via ancestor",
			actor:     member,
			userRoots: userRoots,
			raw:       filepath.Join(fx.root, "newA", "newB"),
			want:      filepath.Join(fx.root, "newA", "newB"),
		},
		{
			name:       "empty raw path denied for member",
			actor:      member,
			userRoots:  userRoots,
			raw:        "",
			wantForbid: "empty_path",
		},
		{
			name:       "whitespace raw path denied for member",
			actor:      member,
			userRoots:  userRoots,
			raw:        "   ",
			wantForbid: "empty_path",
		},
		{
			name:       "root slash denied for member",
			actor:      member,
			userRoots:  userRoots,
			raw:        string(filepath.Separator),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "outside directory denied",
			actor:      member,
			userRoots:  userRoots,
			raw:        fx.outside,
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "dotdot escape denied",
			actor:      member,
			userRoots:  userRoots,
			raw:        filepath.Join(fx.root, "sub", "..", "..", "outside"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "symlink escape to outside denied",
			actor:      member,
			userRoots:  userRoots,
			raw:        escapeLink,
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "nested path below escaping symlink denied",
			actor:      member,
			userRoots:  userRoots,
			raw:        filepath.Join(escapeLink, "new-child", "deep"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "dangling symlink denied",
			actor:      member,
			userRoots:  userRoots,
			raw:        dangling,
			wantForbid: "invalid_path",
		},
		{
			name:       "path through regular file is invalid",
			actor:      member,
			userRoots:  userRoots,
			raw:        filepath.Join(regular, "child"),
			wantForbid: "invalid_path",
		},
		{
			name:  "admin may browse outside whitelist",
			actor: admin,
			raw:   fx.outside,
			want:  fx.outside,
		},
		{
			name:  "admin empty path resolves to root",
			actor: admin,
			raw:   "",
			want:  string(filepath.Separator),
		},
		{
			name:  "admin symlink escape is canonicalized",
			actor: admin,
			raw:   escapeLink,
			want:  fx.outside,
		},
		{
			name:       "admin dangling symlink still invalid",
			actor:      admin,
			raw:        dangling,
			wantForbid: "invalid_path",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := policy.CheckBrowse(ctx, tc.actor, tc.userRoots, tc.raw)
			if tc.wantForbid != "" {
				assertPathForbidden(t, err, tc.wantForbid)
				return
			}
			if err != nil {
				t.Fatalf("CheckBrowse(%q) err=%v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("CheckBrowse(%q)=%q want %q", tc.raw, got, tc.want)
			}
		})
	}

	t.Run("no roots configured denies member even valid-looking path", func(t *testing.T) {
		empty := mustPathPolicy(t)
		_, err := empty.CheckBrowse(ctx, member, nil, fx.root)
		assertPathForbidden(t, err, "no_allowed_roots")
	})

	t.Run("nil policy forbids member", func(t *testing.T) {
		var nilPolicy *PathPolicy
		_, err := nilPolicy.CheckBrowse(ctx, member, nil, fx.root)
		assertPathForbidden(t, err, "no_allowed_roots")
	})

	t.Run("literal policy normalizes roots lazily", func(t *testing.T) {
		literal := &PathPolicy{AllowedParentRoots: []string{fx.root}}
		got, err := literal.CheckBrowse(ctx, member, nil, filepath.Join(fx.root, "sub"))
		if err != nil || got != filepath.Join(fx.root, "sub") {
			t.Fatalf("literal policy CheckBrowse=%q err=%v", got, err)
		}
	})

	t.Run("canceled context errors", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := policy.CheckBrowse(canceled, member, userRoots, fx.root)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v want context.Canceled", err)
		}
	})
}

func TestResolveWithinRoot(t *testing.T) {
	fx := newPathFixture(t)
	policy := mustPathPolicy(t, fx.root)

	escape := filepath.Join(fx.root, "escape")
	if err := os.Symlink(fx.outside, escape); err != nil {
		t.Fatal(err)
	}

	okCases := []string{
		fx.root,
		filepath.Join(fx.root, "sub"),
		filepath.Join(fx.root, "newA", "newB"),
		filepath.Join(fx.root, "中文 目录", "子目录"),
	}
	for _, raw := range okCases {
		got, err := policy.ResolveWithinRoot(raw)
		if err != nil {
			t.Errorf("ResolveWithinRoot(%q) err=%v", raw, err)
			continue
		}
		if got != raw {
			t.Errorf("ResolveWithinRoot(%q)=%q want %q", raw, got, raw)
		}
	}
	badCases := []struct {
		raw    string
		reason string
	}{
		{"", "invalid_path"},
		{"   ", "invalid_path"},
		{fx.outside, "outside_allowed_roots"},
		{fx.evil, "outside_allowed_roots"},
		{filepath.Join(fx.root, "..", "outside"), "outside_allowed_roots"},
		{escape, "outside_allowed_roots"},
		{filepath.Join(escape, "child"), "outside_allowed_roots"},
		{string(filepath.Separator), "outside_allowed_roots"},
	}
	for _, tc := range badCases {
		_, err := policy.ResolveWithinRoot(tc.raw)
		assertPathForbidden(t, err, tc.reason)
	}

	empty := mustPathPolicy(t)
	if _, err := empty.ResolveWithinRoot(fx.root); err == nil {
		t.Fatalf("empty policy ResolveWithinRoot should fail")
	}
}

func TestCheckSuggestRoots(t *testing.T) {
	fx := newPathFixture(t)
	policy := mustPathPolicy(t, fx.root)
	ctx := context.Background()
	member := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}
	userRoots := []string{fx.userRoot}

	escape := filepath.Join(fx.root, "escape")
	if err := os.Symlink(fx.outside, escape); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		actor      Principal
		userRoots  []string
		roots      []string
		wantForbid string
	}{
		{
			name:      "all roots within allowed parent",
			actor:     member,
			userRoots: userRoots,
			roots:     []string{fx.root, filepath.Join(fx.root, "sub")},
		},
		{
			name:      "user project root allowed",
			actor:     member,
			userRoots: userRoots,
			roots:     []string{filepath.Join(fx.userRoot, "app")},
		},
		{
			name:       "single out-of-root root rejects whole batch",
			actor:      member,
			userRoots:  userRoots,
			roots:      []string{filepath.Join(fx.root, "sub"), fx.outside},
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "sibling prefix root rejected",
			actor:      member,
			userRoots:  userRoots,
			roots:      []string{fx.evil},
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "symlink escape root rejected",
			actor:      member,
			userRoots:  userRoots,
			roots:      []string{escape},
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "empty roots rejected for member",
			actor:      member,
			userRoots:  userRoots,
			roots:      nil,
			wantForbid: "empty_roots",
		},
		{
			name:       "blank root entry rejected",
			actor:      member,
			userRoots:  userRoots,
			roots:      []string{"   "},
			wantForbid: "invalid_path",
		},
		{
			name:  "admin any roots allowed",
			actor: admin,
			roots: []string{fx.outside, filepath.Join(fx.root, "sub")},
		},
		{
			name:  "admin empty roots allowed",
			actor: admin,
			roots: nil,
		},
		{
			name:       "admin blank root invalid",
			actor:      admin,
			roots:      []string{""},
			wantForbid: "invalid_path",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := policy.CheckSuggestRoots(ctx, tc.actor, tc.userRoots, tc.roots)
			if tc.wantForbid != "" {
				assertPathForbidden(t, err, tc.wantForbid)
				return
			}
			if err != nil {
				t.Fatalf("CheckSuggestRoots err=%v", err)
			}
		})
	}

	t.Run("no allowed roots rejects member", func(t *testing.T) {
		empty := mustPathPolicy(t)
		err := empty.CheckSuggestRoots(ctx, member, nil, []string{fx.root})
		assertPathForbidden(t, err, "no_allowed_roots")
	})
	t.Run("canceled context", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		err := policy.CheckSuggestRoots(canceled, member, userRoots, []string{fx.root})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v want context.Canceled", err)
		}
	})
}

func TestCheckMkdir(t *testing.T) {
	fx := newPathFixture(t)
	policy := mustPathPolicy(t, fx.root)
	ctx := context.Background()
	member := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}

	escape := filepath.Join(fx.root, "escape")
	if err := os.Symlink(fx.outside, escape); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		actor      Principal
		raw        string
		want       string
		wantForbid string
	}{
		{
			name:  "nested not-yet-created dir inside allowed parent root allowed",
			actor: member,
			raw:   filepath.Join(fx.root, "newA", "newB"),
			want:  filepath.Join(fx.root, "newA", "newB"),
		},
		{
			name:  "existing subdirectory inside allowed root allowed",
			actor: member,
			raw:   filepath.Join(fx.root, "sub"),
			want:  filepath.Join(fx.root, "sub"),
		},
		{
			name:  "chinese space dir under allowed root allowed",
			actor: member,
			raw:   filepath.Join(fx.root, "新 目录", "层2"),
			want:  filepath.Join(fx.root, "新 目录", "层2"),
		},
		{
			name:       "user project root not allowed for mkdir by member",
			actor:      member,
			raw:        filepath.Join(fx.userRoot, "newdir"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "outside denied",
			actor:      member,
			raw:        filepath.Join(fx.outside, "newdir"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "dotdot escape denied",
			actor:      member,
			raw:        filepath.Join(fx.root, "..", "outside", "newdir"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "sibling prefix denied",
			actor:      member,
			raw:        filepath.Join(fx.evil, "newdir"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "sibling proj2 denied",
			actor:      member,
			raw:        filepath.Join(fx.sibling2, "newdir"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "symlink escape denied",
			actor:      member,
			raw:        filepath.Join(escape, "newdir", "nested"),
			wantForbid: "outside_allowed_roots",
		},
		{
			name:       "empty path denied",
			actor:      member,
			raw:        "",
			wantForbid: "empty_path",
		},
		{
			name:  "admin may mkdir outside whitelist",
			actor: admin,
			raw:   filepath.Join(fx.outside, "admin-new", "deep"),
			want:  filepath.Join(fx.outside, "admin-new", "deep"),
		},
		{
			name:       "admin empty path still denied",
			actor:      admin,
			raw:        "",
			wantForbid: "empty_path",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := policy.CheckMkdir(ctx, tc.actor, tc.raw)
			if tc.wantForbid != "" {
				assertPathForbidden(t, err, tc.wantForbid)
				return
			}
			if err != nil {
				t.Fatalf("CheckMkdir(%q) err=%v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("CheckMkdir(%q)=%q want %q", tc.raw, got, tc.want)
			}
		})
	}

	t.Run("no roots configured denies member", func(t *testing.T) {
		empty := mustPathPolicy(t)
		_, err := empty.CheckMkdir(ctx, member, filepath.Join(fx.root, "newdir"))
		assertPathForbidden(t, err, "no_allowed_roots")
	})
	t.Run("canceled context", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := policy.CheckMkdir(canceled, member, filepath.Join(fx.root, "newdir"))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v want context.Canceled", err)
		}
	})
}

func TestFilterRecentRoots(t *testing.T) {
	fx := newPathFixture(t)
	policy := mustPathPolicy(t, fx.root)
	member := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}
	userRoots := []string{fx.userRoot}

	escape := filepath.Join(fx.root, "escape")
	if err := os.Symlink(fx.outside, escape); err != nil {
		t.Fatal(err)
	}
	insideLink := filepath.Join(fx.root, "alias")
	if err := os.Symlink(filepath.Join(fx.root, "sub"), insideLink); err != nil {
		t.Fatal(err)
	}

	recent := []string{
		fx.outside,                        // private/outside -> filtered
		fx.root,                           // allowed parent child -> kept
		filepath.Join(fx.root, "sub"),     // kept
		filepath.Join(fx.userRoot, "app"), // authorized project -> kept
		filepath.Join(fx.evil, "child"),   // sibling prefix -> filtered
		string(filepath.Separator),        // root slash -> filtered
		"",                                // empty -> filtered
		"   ",                             // blank -> filtered
		fx.outside + "/../proj/sub",       // cleans to allowed path? resolves to root/sub dup -> dedup
		escape,                            // symlink escape -> filtered
		insideLink,                        // resolves to root/sub duplicate -> dropped
		fx.root,                           // duplicate -> dropped
		filepath.Join(fx.root, "中文 目录", "子目录"), // kept
		"/home/someone-else/private",           // filtered
	}

	got := policy.FilterRecentRoots(member, userRoots, recent)
	want := []string{
		fx.root,
		filepath.Join(fx.root, "sub"),
		filepath.Join(fx.userRoot, "app"),
		filepath.Join(fx.root, "中文 目录", "子目录"),
	}
	if len(got) != len(want) {
		t.Fatalf("FilterRecentRoots=%v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("FilterRecentRoots=%v want %v", got, want)
		}
	}
	joined := strings.Join(got, "|")
	for _, secret := range []string{fx.outside, fx.evil, fx.sibling2, "someone-else"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("FilterRecentRoots leaked %q in %v", secret, got)
		}
	}
	for _, item := range got {
		if item == string(filepath.Separator) {
			t.Fatalf("FilterRecentRoots kept root slash: %v", got)
		}
	}

	// Admin keeps all non-empty entries in original order, deduplicated as provided.
	adminGot := policy.FilterRecentRoots(admin, nil, []string{fx.outside, "", fx.root, fx.outside, "/tmp"})
	adminWant := []string{fx.outside, fx.root, "/tmp"}
	if len(adminGot) != len(adminWant) {
		t.Fatalf("admin FilterRecentRoots=%v want %v", adminGot, adminWant)
	}
	for i := range adminWant {
		if adminGot[i] != adminWant[i] {
			t.Fatalf("admin FilterRecentRoots=%v want %v", adminGot, adminWant)
		}
	}

	// No allowed roots: member gets a non-nil empty slice.
	empty := mustPathPolicy(t)
	emptyGot := empty.FilterRecentRoots(member, nil, recent)
	if emptyGot == nil || len(emptyGot) != 0 {
		t.Fatalf("empty policy FilterRecentRoots=%v want non-nil empty", emptyGot)
	}
	// Nil policy behaves like no roots for member.
	var nilPolicy *PathPolicy
	if got := nilPolicy.FilterRecentRoots(member, nil, recent); len(got) != 0 {
		t.Fatalf("nil policy FilterRecentRoots=%v want empty", got)
	}
	// Admin with nil policy still passes through.
	if got := nilPolicy.FilterRecentRoots(admin, nil, []string{fx.outside}); len(got) != 1 || got[0] != fx.outside {
		t.Fatalf("nil policy admin FilterRecentRoots=%v", got)
	}
}

func TestDefaultHomeDir(t *testing.T) {
	fx := newPathFixture(t)
	member := Principal{UserID: "alice", SystemRole: SystemRoleMember}
	admin := Principal{UserID: "root", SystemRole: SystemRoleAdmin}

	policy := mustPathPolicy(t, fx.root, fx.evil)
	for _, p := range []Principal{member, admin} {
		if got := policy.DefaultHomeDir(p, []string{fx.userRoot}); got != fx.root {
			t.Errorf("DefaultHomeDir(%v)=%q want first allowed root %q", p, got, fx.root)
		}
	}

	noRoots := mustPathPolicy(t)
	if got := noRoots.DefaultHomeDir(member, []string{"", "relative-ignored", fx.userRoot}); got != fx.userRoot {
		t.Errorf("DefaultHomeDir fallback=%q want user root %q", got, fx.userRoot)
	}
	if got := noRoots.DefaultHomeDir(member, nil); got != "" {
		t.Errorf("DefaultHomeDir with no roots=%q want empty", got)
	}

	// First allowed root wins even if userProjectRoots is set.
	if got := policy.DefaultHomeDir(member, []string{fx.userRoot}); got == fx.userRoot {
		t.Errorf("DefaultHomeDir must prefer allowed parent root over user project root")
	}

	// Nil policy falls back to first usable user root.
	var nilPolicy *PathPolicy
	if got := nilPolicy.DefaultHomeDir(member, []string{"", fx.userRoot}); got != fx.userRoot {
		t.Errorf("nil policy DefaultHomeDir=%q want %q", got, fx.userRoot)
	}
	if got := nilPolicy.DefaultHomeDir(member, nil); got != "" {
		t.Errorf("nil policy DefaultHomeDir no roots=%q want empty", got)
	}
}

func TestIsWithinRootBoundaryCases(t *testing.T) {
	sep := string(filepath.Separator)
	cases := []struct {
		path string
		root string
		want bool
	}{
		{"/base/proj", "/base/proj", true},
		{"/base/proj/sub", "/base/proj", true},
		{"/base/proj_evil", "/base/proj", false},
		{"/base/proj2", "/base/proj", false},
		{"/base/proj/sub_evil", "/base/proj/sub", false},
		{"/any/path", sep, true},
		{sep, sep, true},
		{"/base/proj", "/base", true},
	}
	for _, tc := range cases {
		if got := isWithinRoot(tc.path, tc.root); got != tc.want {
			t.Errorf("isWithinRoot(%q, %q)=%v want %v", tc.path, tc.root, got, tc.want)
		}
	}
}

func TestCanonicalizePathRelativeAndErrors(t *testing.T) {
	fx := newPathFixture(t)

	// Relative paths resolve against cwd (then whitelist checks still apply).
	got, err := canonicalizePath(".")
	if err != nil {
		t.Fatalf("canonicalizePath(.): %v", err)
	}
	if !filepath.IsAbs(got) {
		t.Fatalf("canonicalizePath(.)=%q not absolute", got)
	}
	// Trailing slash and redundant separators are cleaned.
	got, err = canonicalizePath(fx.root + "//sub/./")
	if err != nil {
		t.Fatalf("canonicalizePath cleaned: %v", err)
	}
	if got != filepath.Join(fx.root, "sub") {
		t.Fatalf("canonicalizePath cleaned=%q want %q", got, filepath.Join(fx.root, "sub"))
	}
	if _, err := canonicalizePath(""); err == nil {
		t.Fatalf("canonicalizePath empty expected error")
	}
	if _, err := canonicalizePath("  "); err == nil {
		t.Fatalf("canonicalizePath blank expected error")
	}
}
