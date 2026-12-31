package selfupdate

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func buildTestArchive(t *testing.T, ver string, withTraversal bool) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	binName := binaryNameFor("linux")
	entries := []struct {
		name string
		body string
	}{
		{"kimimi-gateway/README.md", "readme"},
		{"kimimi-gateway/" + binName, ver},
	}
	if withTraversal {
		entries = append([]struct{ name, body string }{{"../outside-evil", "evil"}}, entries...)
	}
	for _, e := range entries {
		if err := tw.WriteHeader(&tar.Header{Name: e.name, Mode: 0o755, Size: int64(len(e.body)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatalf("tar header: %v", err)
		}
		if _, err := tw.Write([]byte(e.body)); err != nil {
			t.Fatalf("tar write: %v", err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestExtractBinarySkipsTraversalEntries(t *testing.T) {
	dir := t.TempDir()
	archivePath := filepath.Join(dir, "pkg.tar.gz")
	if err := os.WriteFile(archivePath, buildTestArchive(t, "0.2.0-alpha.13", true), 0o600); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(dir, "out", binaryNameFor("linux"))
	if err := extractBinaryFromTarGz(archivePath, binaryNameFor("linux"), dest); err != nil {
		t.Fatalf("extract: %v", err)
	}
	b, err := os.ReadFile(dest)
	if err != nil || string(b) != "0.2.0-alpha.13" {
		t.Fatalf("extracted content %q err=%v", b, err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "outside-evil")); err == nil {
		t.Fatal("traversal entry was written outside dest")
	}
}

type fakeChild struct {
	ver         string
	done        chan struct{}
	once        sync.Once
	forceKilled bool
}

func newFakeChild(ver string) *fakeChild {
	return &fakeChild{ver: ver, done: make(chan struct{})}
}

func (c *fakeChild) stop() {
	c.once.Do(func() { close(c.done) })
}

func (c *fakeChild) Done() <-chan struct{} { return c.done }

func (c *fakeChild) ForceKill() error {
	c.forceKilled = true
	c.stop()
	return nil
}

type supervisorHarness struct {
	t        *testing.T
	stateDir string
	gh       *fakeGitHub
	ctrl     *Controller

	mu             sync.Mutex
	started        []*fakeChild
	active         *fakeChild
	unhealthy      map[string]bool
	probeCalls     []string
	supervisorDone chan error
	cancel         context.CancelFunc
}

func newSupervisorHarness(t *testing.T, initialVer string) *supervisorHarness {
	t.Helper()
	stateDir := t.TempDir()
	binPath := versionBinaryPath(stateDir, initialVer)
	if err := writeAtomic(binPath, []byte(initialVer), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeCurrentPointer(stateDir, initialVer); err != nil {
		t.Fatal(err)
	}
	h := &supervisorHarness{
		t:         t,
		stateDir:  stateDir,
		gh:        &fakeGitHub{files: map[string][]byte{}},
		unhealthy: map[string]bool{},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/supervisor/stop" && r.Header.Get("X-Supervisor-Token") != "" {
			h.mu.Lock()
			cur := h.active
			h.mu.Unlock()
			if cur != nil {
				cur.stop()
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	listenAddr := strings.TrimPrefix(srv.URL, "http://")

	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.supervisorDone = make(chan error, 1)
	cfg := SupervisorConfig{
		StateDir:      stateDir,
		ListenAddr:    listenAddr,
		ExecPath:      binPath,
		TickInterval:  25 * time.Millisecond,
		StopTimeout:   500 * time.Millisecond,
		BackoffBase:   20 * time.Millisecond,
		HealthTimeout: time.Second,
		GitHub:        h.gh,
		Hooks: SupervisorHooks{
			StartChild: func(ver, bin string) (ChildHandle, error) {
				c := newFakeChild(ver)
				h.mu.Lock()
				h.started = append(h.started, c)
				h.active = c
				h.mu.Unlock()
				return c, nil
			},
			ProbeHealth: func(ctx context.Context, ver string) error {
				h.mu.Lock()
				defer h.mu.Unlock()
				h.probeCalls = append(h.probeCalls, ver)
				if h.unhealthy[ver] {
					return fmt.Errorf("unhealthy version %s", ver)
				}
				return nil
			},
		},
		SmokeVersion: func(ctx context.Context, bin string) (string, error) {
			b, err := os.ReadFile(bin)
			if err != nil {
				return "", err
			}
			return normalizeVersion(string(b)), nil
		},
	}
	go func() { h.supervisorDone <- RunSupervisor(ctx, cfg) }()

	h.ctrl = NewController(stateDir, initialVer, h.gh)
	h.ctrl.supervisedFn = func() bool { return true }
	t.Cleanup(h.stop)
	h.waitFor(func() bool { return h.runningCount() >= 1 }, "initial child start")
	return h
}

func (h *supervisorHarness) stop() {
	h.cancel()
	select {
	case <-h.supervisorDone:
	case <-time.After(5 * time.Second):
		h.t.Error("supervisor did not stop within 5s")
	}
}

func (h *supervisorHarness) runningCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.started {
		select {
		case <-c.done:
		default:
			n++
		}
	}
	return n
}

func (h *supervisorHarness) startedVersions() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.started))
	for _, c := range h.started {
		out = append(out, c.ver)
	}
	return out
}

func (h *supervisorHarness) activeStopped() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.active == nil {
		return true
	}
	select {
	case <-h.active.done:
		return true
	default:
		return false
	}
}

func (h *supervisorHarness) waitFor(cond func() bool, what string) {
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for %s", what)
}

func (h *supervisorHarness) publishVersion(ver string, badSum bool) {
	archiveName := archiveAssetName(ver, "linux", "amd64")
	archiveURL := "https://example.invalid/" + archiveName
	sumsURL := "https://example.invalid/SHA256SUMS.txt"
	archiveBytes := buildTestArchive(h.t, ver, false)
	h.gh.files[archiveURL] = archiveBytes
	sum := sha256Hex(archiveBytes)
	if badSum {
		sum = strings.Repeat("0", 64)
	}
	sumsBody := fmt.Sprintf("%s  %s\n", sum, archiveName)
	h.gh.files[sumsURL] = []byte(sumsBody)
	h.gh.releases = []Release{{
		TagName:    "v" + ver,
		Prerelease: true,
		Assets: []ReleaseAsset{
			{Name: archiveName, BrowserDownloadURL: archiveURL},
			{Name: "SHA256SUMS.txt", BrowserDownloadURL: sumsURL},
		},
	}}
}

func TestSupervisorUpdateSucceeds(t *testing.T) {
	h := newSupervisorHarness(t, "0.2.0-alpha.12")
	h.publishVersion("0.2.0-alpha.13", false)

	st, err := h.ctrl.Apply("0.2.0-alpha.13")
	if err != nil || st.State != StateQueued {
		t.Fatalf("Apply: %+v err=%v", st, err)
	}
	h.waitFor(func() bool { return h.ctrl.Status().State == StateSucceeded }, "succeeded status")

	if got := readCurrentPointer(h.stateDir); got != "0.2.0-alpha.13" {
		t.Fatalf("current.txt = %q", got)
	}
	vers := h.startedVersions()
	if len(vers) != 2 || vers[0] != "0.2.0-alpha.12" || vers[1] != "0.2.0-alpha.13" {
		t.Fatalf("started sequence = %v", vers)
	}
	if st := h.ctrl.Status(); st.CurrentVersion != "0.2.0-alpha.13" || st.Supervised != true {
		t.Fatalf("final status = %+v", st)
	}
}

func TestSupervisorChecksumMismatchKeepsOldChild(t *testing.T) {
	h := newSupervisorHarness(t, "0.2.0-alpha.12")
	h.publishVersion("0.2.0-alpha.13", true)

	if _, err := h.ctrl.Apply("0.2.0-alpha.13"); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	h.waitFor(func() bool { return h.ctrl.Status().State == StateFailed }, "failed status")

	if got := readCurrentPointer(h.stateDir); got != "0.2.0-alpha.12" {
		t.Fatalf("current.txt changed to %q", got)
	}
	if h.activeStopped() {
		t.Fatal("old child was stopped on checksum failure")
	}
	if vers := h.startedVersions(); len(vers) != 1 {
		t.Fatalf("unexpected child starts: %v", vers)
	}
}

func TestSupervisorHealthFailureRollsBack(t *testing.T) {
	h := newSupervisorHarness(t, "0.2.0-alpha.12")
	h.publishVersion("0.2.0-alpha.13", false)
	h.mu.Lock()
	h.unhealthy["0.2.0-alpha.13"] = true
	h.mu.Unlock()

	if _, err := h.ctrl.Apply("0.2.0-alpha.13"); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	h.waitFor(func() bool { return h.ctrl.Status().State == StateRolledBack }, "rolled_back status")

	if got := readCurrentPointer(h.stateDir); got != "0.2.0-alpha.12" {
		t.Fatalf("current.txt after rollback = %q", got)
	}
	vers := h.startedVersions()
	if len(vers) != 3 || vers[2] != "0.2.0-alpha.12" {
		t.Fatalf("started sequence after rollback = %v", vers)
	}
	if h.runningCount() != 1 {
		t.Fatalf("running child count = %d, want 1", h.runningCount())
	}
}

func TestSupervisorRestartsUnexpectedlyExitedChild(t *testing.T) {
	h := newSupervisorHarness(t, "0.2.0-alpha.12")
	h.mu.Lock()
	first := h.active
	h.mu.Unlock()
	first.stop()
	h.waitFor(func() bool { return len(h.startedVersions()) >= 2 }, "automatic child restart")
	vers := h.startedVersions()
	if vers[1] != "0.2.0-alpha.12" {
		t.Fatalf("restarted version = %s", vers[1])
	}
}
