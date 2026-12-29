package preview

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func mustMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
}

func writeTestFile(t *testing.T, path string, content []byte) {
	t.Helper()
	mustMkdir(t, filepath.Dir(path))
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func mustSymlink(t *testing.T, target, link string) {
	t.Helper()
	mustMkdir(t, filepath.Dir(link))
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s -> %s: %v", link, target, err)
	}
}

type staticResolver struct {
	mu    sync.RWMutex
	roots map[string][]string
	err   error
}

func newStaticResolver(roots ...string) *staticResolver {
	r := &staticResolver{roots: map[string][]string{}}
	r.set("u1", roots...)
	return r
}

func (r *staticResolver) set(userID string, roots ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.roots == nil {
		r.roots = map[string][]string{}
	}
	r.roots[userID] = append([]string(nil), roots...)
}

func (r *staticResolver) setErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

func (r *staticResolver) resolve(_ context.Context, userID string) ([]string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.err != nil {
		return nil, r.err
	}
	return append([]string(nil), r.roots[userID]...), nil
}

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock(t time.Time) *testClock { return &testClock{t: t} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func basePolicyFixture(t *testing.T) (tmp, root, evil, outside string, policy *Policy, resolver *staticResolver) {
	t.Helper()
	tmp = t.TempDir()
	root = filepath.Join(tmp, "proj")
	evil = filepath.Join(tmp, "proj_evil")
	outside = filepath.Join(tmp, "outside")
	mustMkdir(t, root)
	mustMkdir(t, evil)
	mustMkdir(t, outside)
	resolver = newStaticResolver(root)
	policy = NewPolicy(nil, resolver.resolve)
	return
}

func requirePolicyError(t *testing.T, err error, wantReason string) *PolicyError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected policy error, got nil")
	}
	var pe *PolicyError
	if !errors.As(err, &pe) {
		t.Fatalf("err=%v (%T) is not *PolicyError", err, err)
	}
	if pe.Code != CodePathForbiddenByPolicy {
		t.Fatalf("Code=%d want %d", pe.Code, CodePathForbiddenByPolicy)
	}
	if pe.GatewayCode() != CodePathForbiddenByPolicy {
		t.Fatalf("GatewayCode=%d want %d", pe.GatewayCode(), CodePathForbiddenByPolicy)
	}
	if wantReason != "" && pe.Reason != wantReason {
		t.Fatalf("Reason=%q want %q", pe.Reason, wantReason)
	}
	return pe
}

func TestPolicyAllowsWhitelistedFile(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	file := filepath.Join(root, "docs", "readme.md")
	writeTestFile(t, file, []byte("# hi"))
	got, err := policy.Resolve(context.Background(), "u1", file)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got != file {
		t.Fatalf("got %q want %q", got, file)
	}
}

func TestPolicyAllowsChineseFilename(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	file := filepath.Join(root, "文档", "设计说明.md")
	writeTestFile(t, file, []byte("# 中文"))
	got, err := policy.Resolve(context.Background(), "u1", file)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got != file {
		t.Fatalf("got %q want %q", got, file)
	}
}

func TestPolicyRejectsTraversalOutsideRoot(t *testing.T) {
	_, root, _, outside, policy, _ := basePolicyFixture(t)
	secret := filepath.Join(outside, "secret.txt")
	writeTestFile(t, secret, []byte("secret"))
	cases := []string{
		filepath.Join(root, "..", "outside", "secret.txt"),
		filepath.Join(root, "docs", "..", "..", "outside", "secret.txt"),
		"../outside/secret.txt",
		"../../etc/passwd",
	}
	for _, raw := range cases {
		_, err := policy.Resolve(context.Background(), "u1", raw)
		pe := requirePolicyError(t, err, "")
		if pe.Reason != ReasonOutsideRoots && pe.Reason != ReasonSensitiveDir {
			t.Fatalf("raw=%q reason=%q", raw, pe.Reason)
		}
	}
}

func TestPolicyRejectsAbsoluteOutsidePath(t *testing.T) {
	_, root, _, outside, policy, _ := basePolicyFixture(t)
	secret := filepath.Join(outside, "notes.txt")
	writeTestFile(t, secret, []byte("x"))
	_, err := policy.Resolve(context.Background(), "u1", secret)
	requirePolicyError(t, err, ReasonOutsideRoots)

	_, err = policy.Resolve(context.Background(), "u1", filepath.Join(root, "..", "outside", "notes.txt"))
	requirePolicyError(t, err, ReasonOutsideRoots)
}

func TestPolicyRejectsSiblingPrefixEscape(t *testing.T) {
	_, _, evil, _, policy, _ := basePolicyFixture(t)
	file := filepath.Join(evil, "leak.txt")
	writeTestFile(t, file, []byte("leak"))
	_, err := policy.Resolve(context.Background(), "u1", file)
	requirePolicyError(t, err, ReasonOutsideRoots)
}

func TestPolicyRejectsSymlinkToOutsideSecret(t *testing.T) {
	_, root, _, outside, policy, _ := basePolicyFixture(t)
	secret := filepath.Join(outside, "private.txt")
	writeTestFile(t, secret, []byte("private"))
	link := filepath.Join(root, "innocent.txt")
	mustSymlink(t, secret, link)
	_, err := policy.Resolve(context.Background(), "u1", link)
	pe := requirePolicyError(t, err, ReasonOutsideRoots)
	if strings.Contains(pe.Error(), outside) || strings.Contains(pe.Error(), root) {
		t.Fatalf("error leaked whitelist/outside path: %q", pe.Error())
	}
}

func TestPolicyRejectsSymlinkToSensitiveFile(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	key := filepath.Join(root, "internal", "id_ed25519")
	writeTestFile(t, key, []byte("PRIVATE KEY"))
	link := filepath.Join(root, "harmless.txt")
	mustSymlink(t, key, link)
	_, err := policy.Resolve(context.Background(), "u1", link)
	requirePolicyError(t, err, ReasonSensitiveFile)
}

func TestPolicyAllowsInternalSymlink(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	target := filepath.Join(root, "docs", "real.md")
	writeTestFile(t, target, []byte("real"))
	link := filepath.Join(root, "alias.md")
	mustSymlink(t, target, link)
	got, err := policy.Resolve(context.Background(), "u1", link)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got != target {
		t.Fatalf("internal symlink should resolve to target: got %q want %q", got, target)
	}
}

func TestPolicyRejectsDirectorySymlinkEscape(t *testing.T) {
	_, root, _, outside, policy, _ := basePolicyFixture(t)
	writeTestFile(t, filepath.Join(outside, "dir", "x.txt"), []byte("x"))
	dirLink := filepath.Join(root, "linked")
	mustSymlink(t, filepath.Join(outside, "dir"), dirLink)
	_, err := policy.Resolve(context.Background(), "u1", filepath.Join(dirLink, "x.txt"))
	requirePolicyError(t, err, ReasonOutsideRoots)
}

func TestPolicySensitiveBasenameTable(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	denied := []string{
		".env",
		".env.local",
		".env.production",
		"id_rsa",
		"id_rsa.pub",
		"id_ed25519",
		"id_ecdsa",
		"id_dsa",
		"key.pem",
		"tls.key",
		"cert.p12",
		"cert.pfx",
		"store.jks",
		"app.keystore",
		"credentials",
		".netrc",
		".npmrc",
		".pgpass",
		".git-credentials",
		"server.token",
		"hook_secret",
		"bootstrap_token",
	}
	for _, name := range denied {
		path := filepath.Join(root, name)
		writeTestFile(t, path, []byte("x"))
		_, err := policy.Resolve(context.Background(), "u1", path)
		pe := requirePolicyError(t, err, "")
		if pe.Reason != ReasonSensitiveFile {
			t.Fatalf("%s: reason=%q want %q", name, pe.Reason, ReasonSensitiveFile)
		}
	}
	allowed := []string{".env.example", ".env.sample", "README.md", "key.pem.txt"}
	for _, name := range allowed {
		path := filepath.Join(root, name)
		writeTestFile(t, path, []byte("x"))
		if _, err := policy.Resolve(context.Background(), "u1", path); err != nil {
			t.Fatalf("%s should be allowed, got %v", name, err)
		}
	}
}

func TestPolicySensitiveNamesCaseInsensitive(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	for _, name := range []string{".ENV", "ID_RSA", "Server.Token", "Cert.PEM", ".NPMRC"} {
		_, err := policy.Resolve(context.Background(), "u1", filepath.Join(root, name))
		pe := requirePolicyError(t, err, "")
		if pe.Reason != ReasonSensitiveFile {
			t.Fatalf("%s: reason=%q", name, pe.Reason)
		}
	}
}

func TestPolicySensitiveDirectoryTable(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	dirs := []string{
		".ssh/config",
		".gnupg/pubring.kbx",
		".aws/config",
		".kube/config",
		".docker/config.json",
		".git/config",
		".git/objects/ab/cdef",
	}
	for _, rel := range dirs {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if strings.Contains(rel, "/") {
			writeTestFile(t, path, []byte("[x]"))
		} else {
			mustMkdir(t, path)
		}
		_, err := policy.Resolve(context.Background(), "u1", path)
		pe := requirePolicyError(t, err, "")
		if pe.Reason != ReasonSensitiveDir && pe.Reason != ReasonSensitiveFile {
			t.Fatalf("%s: reason=%q", rel, pe.Reason)
		}
	}
	_, err := policy.Resolve(context.Background(), "u1", filepath.Join(root, ".ssh", "config"))
	requirePolicyError(t, err, ReasonSensitiveDir)
}

func TestPolicySSHPrivateKeySymlinkRejected(t *testing.T) {
	_, root, _, outside, policy, _ := basePolicyFixture(t)
	extKey := filepath.Join(outside, "id_ed25519")
	writeTestFile(t, extKey, []byte("PRIVATE"))
	sshDir := filepath.Join(root, ".ssh")
	mustMkdir(t, sshDir)
	link := filepath.Join(sshDir, "id_ed25519")
	mustSymlink(t, extKey, link)
	_, err := policy.Resolve(context.Background(), "u1", link)
	requirePolicyError(t, err, "")
}

func TestPolicySystemDirsHardBlacklistedEvenWithWideRoot(t *testing.T) {
	tmp := t.TempDir()
	resolver := newStaticResolver("/")
	policy := NewPolicy([]string{"/"}, resolver.resolve)
	paths := []string{"/etc/shadow", "/etc/passwd", "/proc/self/environ", "/sys/kernel/notes", "/dev/null", "/boot"}
	for _, p := range paths {
		_, err := policy.Resolve(context.Background(), "u1", p)
		pe := requirePolicyError(t, err, "")
		if pe.Reason != ReasonSensitiveDir && pe.Reason != ReasonSensitiveFile {
			t.Fatalf("%s: reason=%q", p, pe.Reason)
		}
	}
	// Even when the user's whitelist root is /etc.
	etcPolicy := NewPolicy(nil, func(context.Context, string) ([]string, error) {
		return []string{"/etc"}, nil
	})
	_, err := etcPolicy.Resolve(context.Background(), "u1", "/etc/shadow")
	requirePolicyError(t, err, "")
	_ = tmp
}

func TestPolicyPermissionRevocationEmptyResolverFailClosed(t *testing.T) {
	_, root, _, _, policy, resolver := basePolicyFixture(t)
	file := filepath.Join(root, "a.txt")
	writeTestFile(t, file, []byte("a"))
	if _, err := policy.Resolve(context.Background(), "u1", file); err != nil {
		t.Fatalf("initial resolve: %v", err)
	}
	resolver.set("u1")
	_, err := policy.Resolve(context.Background(), "u1", file)
	requirePolicyError(t, err, ReasonNoAllowedRoots)
}

func TestPolicyNilResolverAndNoParentRootsFailsClosed(t *testing.T) {
	tmp := t.TempDir()
	file := filepath.Join(tmp, "a.txt")
	writeTestFile(t, file, []byte("a"))
	policy := NewPolicy(nil, nil)
	_, err := policy.Resolve(context.Background(), "u1", file)
	requirePolicyError(t, err, ReasonNoAllowedRoots)
}

func TestPolicyResolverErrorFailsClosed(t *testing.T) {
	tmp := t.TempDir()
	file := filepath.Join(tmp, "a.txt")
	writeTestFile(t, file, []byte("a"))
	resolver := newStaticResolver()
	resolver.setErr(errors.New("acl store down"))
	policy := NewPolicy(nil, resolver.resolve)
	_, err := policy.Resolve(context.Background(), "u1", file)
	requirePolicyError(t, err, ReasonRootResolutionFail)
}

func TestPolicyRejectsNULByte(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	_, err := policy.Resolve(context.Background(), "u1", root+"/a\x00b")
	requirePolicyError(t, err, ReasonInvalidPath)
}

func TestPolicyRelativePathResolvesAgainstRoots(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	target := filepath.Join(root, "docs", "guide.md")
	writeTestFile(t, target, []byte("# guide"))
	got, err := policy.Resolve(context.Background(), "u1", "docs/guide.md")
	if err != nil {
		t.Fatalf("Resolve relative: %v", err)
	}
	if got != target {
		t.Fatalf("got %q want %q", got, target)
	}
}

func TestPolicyParentRootsAndResolverUnion(t *testing.T) {
	tmp := t.TempDir()
	parentRoot := filepath.Join(tmp, "parent")
	userRoot := filepath.Join(tmp, "user")
	for _, dir := range []string{parentRoot, userRoot} {
		mustMkdir(t, dir)
		writeTestFile(t, filepath.Join(dir, "a.txt"), []byte("a"))
	}
	resolver := newStaticResolver(userRoot)
	policy := NewPolicy([]string{parentRoot}, resolver.resolve)
	for _, dir := range []string{parentRoot, userRoot} {
		if _, err := policy.Resolve(context.Background(), "u1", filepath.Join(dir, "a.txt")); err != nil {
			t.Fatalf("union root %s should be allowed: %v", dir, err)
		}
	}
}

func TestPolicyErrorDoesNotLeakWhitelistPath(t *testing.T) {
	_, root, _, outside, policy, _ := basePolicyFixture(t)
	secret := filepath.Join(outside, "other-user-dir", "private.txt")
	writeTestFile(t, secret, []byte("x"))
	_, err := policy.Resolve(context.Background(), "u1", secret)
	pe := requirePolicyError(t, err, ReasonOutsideRoots)
	if pe.FileName != "private.txt" {
		t.Fatalf("FileName=%q want private.txt", pe.FileName)
	}
	msg := pe.Error()
	if strings.Contains(msg, root) || strings.Contains(msg, outside) || strings.Contains(msg, "other-user-dir") {
		t.Fatalf("error leaked directory path: %q", msg)
	}
}

func TestPolicyFileNotFound(t *testing.T) {
	_, root, _, _, policy, _ := basePolicyFixture(t)
	_, err := policy.Resolve(context.Background(), "u1", filepath.Join(root, "missing.txt"))
	if !errors.Is(err, ErrPathNotFound) {
		t.Fatalf("err=%v want ErrPathNotFound", err)
	}
}

func TestPolicyAllowedParentRootsWithoutResolver(t *testing.T) {
	tmp := t.TempDir()
	root := filepath.Join(tmp, "root")
	writeTestFile(t, filepath.Join(root, "a.txt"), []byte("a"))
	policy := NewPolicy([]string{root}, nil)
	if _, err := policy.Resolve(context.Background(), "u1", filepath.Join(root, "a.txt")); err != nil {
		t.Fatalf("allowed parent root should work: %v", err)
	}
}
