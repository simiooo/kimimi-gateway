package selfupdate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/config"
	upsupervisor "github.com/simiooo/kimimi-gateway/internal/supervisor"
	"github.com/simiooo/kimimi-gateway/internal/version"
)

type ChildHandle interface {
	Done() <-chan struct{}
	ForceKill() error
}

type osChildHandle struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func (h *osChildHandle) Done() <-chan struct{} { return h.done }

func (h *osChildHandle) ForceKill() error {
	killChildProc(h.cmd)
	return nil
}

type SupervisorHooks struct {
	StartChild  func(ver, binPath string) (ChildHandle, error)
	ProbeHealth func(ctx context.Context, ver string) error
}

type SupervisorConfig struct {
	ConfigPath    string
	ExtraArgs     []string
	StateDir      string
	ListenAddr    string
	GitHub        GitHubAPI
	TickInterval  time.Duration
	HealthTimeout time.Duration
	StopTimeout   time.Duration
	BackoffBase   time.Duration
	ExecPath      string
	Hooks         SupervisorHooks
	SmokeVersion  func(ctx context.Context, binPath string) (string, error)
}

type loop struct {
	cfg         SupervisorConfig
	stateDir    string
	versionsDir string
	listenAddr  string
	baseURL     string
	stopURL     string
	token       string
	gh          GitHubAPI
	current     ChildHandle
	runningVer  string
	lastNonce   string
	failures    int
	smokeFn     func(ctx context.Context, binPath string) (string, error)
}

type watchOutcome int

const (
	outcomeCtx watchOutcome = iota
	outcomeChildDied
	outcomeUpdate
)

func RunSupervisor(ctx context.Context, cfg SupervisorConfig) error {
	if cfg.GitHub == nil {
		cfg.GitHub = NewGitHubAPI("", nil)
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 500 * time.Millisecond
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = 30 * time.Second
	}
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = 8 * time.Second
	}
	if cfg.BackoffBase <= 0 {
		cfg.BackoffBase = time.Second
	}

	stateDir := cfg.StateDir
	listenAddr := cfg.ListenAddr
	if stateDir == "" || listenAddr == "" {
		loaded, err := config.Load(cfg.ConfigPath)
		if err != nil {
			return fmt.Errorf("supervisor load config: %w", err)
		}
		if stateDir == "" {
			stateDir = filepath.Join(loaded.Server.DataDir, "selfupdate")
		}
		if listenAddr == "" {
			listenAddr = loaded.Server.ListenAddr
		}
	}
	base := loopbackBaseURL(listenAddr)
	execPath := cfg.ExecPath
	if execPath == "" {
		execPath, _ = os.Executable()
	}
	l := &loop{
		cfg:         cfg,
		stateDir:    stateDir,
		versionsDir: filepath.Join(stateDir, "versions"),
		listenAddr:  listenAddr,
		baseURL:     base,
		stopURL:     base + "/internal/supervisor/stop",
		token:       randomHex(24),
		gh:          cfg.GitHub,
		smokeFn:     cfg.SmokeVersion,
	}
	if l.smokeFn == nil {
		l.smokeFn = runBinaryVersion
	}
	if execPath == "" {
		return errors.New("supervisor cannot locate executable")
	}
	if err := l.initialize(execPath); err != nil {
		return err
	}
	_ = upsupervisor.SdNotify("READY=1")
	upsupervisor.NotifyWatchdogTicker(ctx)

	for {
		for l.current == nil {
			if ctx.Err() != nil {
				return nil
			}
			if err := l.startCurrent(); err != nil {
				l.failures++
				if !sleepCtx(ctx, l.backoff()) {
					return nil
				}
			}
		}
		outcome, req := l.watch(ctx)
		switch outcome {
		case outcomeCtx:
			l.stopCurrent()
			return nil
		case outcomeChildDied:
			l.current = nil
			l.failures++
			if !sleepCtx(ctx, l.backoff()) {
				return nil
			}
		case outcomeUpdate:
			l.applyUpdate(ctx, req)
		}
	}
}

func (l *loop) initialize(execPath string) error {
	if err := os.MkdirAll(l.versionsDir, 0o700); err != nil {
		return err
	}
	cur := normalizeVersion(version.Version)
	dst := versionBinaryPath(l.stateDir, cur)
	if _, err := os.Stat(dst); os.IsNotExist(err) && execPath != "" {
		if err := copyFilePerm(execPath, dst, 0o755); err != nil {
			return fmt.Errorf("adopt initial binary: %w", err)
		}
	}
	if !validVersion(readCurrentPointer(l.stateDir)) {
		if err := writeCurrentPointer(l.stateDir, cur); err != nil {
			return err
		}
	}
	return nil
}

func loopbackBaseURL(listenAddr string) string {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "http://127.0.0.1:18800"
	}
	if host == "" || host == "0.0.0.0" || host == "::" || host == "[::]" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

func (l *loop) backoff() time.Duration {
	d := l.cfg.BackoffBase
	for i := 0; i < l.failures && i < 6; i++ {
		d *= 2
	}
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	return d
}

func (l *loop) startCurrent() error {
	cur := readCurrentPointer(l.stateDir)
	if !validVersion(cur) {
		cur = normalizeVersion(version.Version)
	}
	return l.startVersion(cur)
}

func (l *loop) startVersion(ver string) error {
	ver = normalizeVersion(ver)
	binPath := versionBinaryPath(l.stateDir, ver)
	if l.cfg.Hooks.StartChild != nil {
		h, err := l.cfg.Hooks.StartChild(ver, binPath)
		if err != nil {
			return err
		}
		l.current = h
		l.runningVer = ver
		return nil
	}
	args := append([]string{"serve"}, []string{"--config", l.cfg.ConfigPath}...)
	args = append(args, l.cfg.ExtraArgs...)
	cmd := exec.Command(binPath, args...)
	prepareChildCmd(cmd)
	cmd.Env = append(filteredEnv(os.Environ()),
		"KIMIMI_SUPERVISOR=1",
		"KIMIMI_SUPERVISOR_TOKEN="+l.token,
		"KIMIMI_SUPERVISOR_DIR="+l.stateDir,
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start child version %s: %w", ver, err)
	}
	cleanupJob := bindChildToSupervisor(cmd.Process.Pid)
	h := &osChildHandle{cmd: cmd, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		if cleanupJob != nil {
			cleanupJob()
		}
		close(h.done)
	}()
	l.current = h
	l.runningVer = ver
	return nil
}

func filteredEnv(in []string) []string {
	out := make([]string, 0, len(in))
	for _, kv := range in {
		if strings.HasPrefix(kv, "KIMIMI_SUPERVISOR=") ||
			strings.HasPrefix(kv, "KIMIMI_SUPERVISOR_TOKEN=") ||
			strings.HasPrefix(kv, "KIMIMI_SUPERVISOR_DIR=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func (l *loop) watch(ctx context.Context) (watchOutcome, updateRequest) {
	t := time.NewTicker(l.cfg.TickInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return outcomeCtx, updateRequest{}
		case <-l.current.Done():
			return outcomeChildDied, updateRequest{}
		case <-t.C:
			raw, err := os.ReadFile(requestFilePath(l.stateDir))
			if err != nil {
				continue
			}
			var req updateRequest
			if err := json.Unmarshal(raw, &req); err != nil || req.Nonce == "" {
				continue
			}
			if req.Nonce == l.lastNonce {
				continue
			}
			st := readStatusFile(l.stateDir)
			if st.Nonce == req.Nonce && isTerminalState(st.State) {
				continue
			}
			return outcomeUpdate, req
		}
	}
}

func isTerminalState(state string) bool {
	return state == StateSucceeded || state == StateRolledBack || state == StateFailed
}

func (l *loop) applyUpdate(ctx context.Context, req updateRequest) {
	l.lastNonce = req.Nonce
	fromVer := l.runningVer
	if fromVer == "" {
		fromVer = readCurrentPointer(l.stateDir)
	}
	started := time.Now().UnixMilli()
	targetVer, err := l.stageRelease(ctx, req, fromVer, started)
	if err != nil {
		_ = writeStatusFile(l.stateDir, persistedStatus{
			State:       StateFailed,
			FromVersion: fromVer,
			ToVersion:   normalizeVersion(req.TargetVersion),
			Detail:      err.Error(),
			StartedAtMs: started,
			Nonce:       req.Nonce,
		})
		return
	}
	l.switchAndVerify(ctx, targetVer, fromVer, req.Nonce, started)
}

func (l *loop) stageRelease(ctx context.Context, req updateRequest, fromVer string, started int64) (string, error) {
	writeStage := func(detail string) {
		_ = writeStatusFile(l.stateDir, persistedStatus{
			State:       StateApplying,
			FromVersion: fromVer,
			ToVersion:   normalizeVersion(req.TargetVersion),
			Detail:      detail,
			StartedAtMs: started,
			Nonce:       req.Nonce,
		})
	}
	writeStage("querying release metadata")
	releases, err := l.gh.ListReleases(ctx)
	if err != nil {
		return "", err
	}
	rel, targetVer := findReleaseForTarget(releases, req.TargetVersion)
	if rel == nil || targetVer == "" {
		return "", fmt.Errorf("release %s not found", req.TargetVersion)
	}
	binPath := versionBinaryPath(l.stateDir, targetVer)
	if _, err := os.Stat(binPath); err == nil {
		if got, verr := l.smokeFn(ctx, binPath); verr == nil && got == targetVer {
			writeStage("using verified cached binary")
			return targetVer, nil
		}
	}
	archiveName := archiveAssetName(targetVer, runtime.GOOS, runtime.GOARCH)
	var archiveAsset, sumsAsset *ReleaseAsset
	for i := range rel.Assets {
		a := &rel.Assets[i]
		switch a.Name {
		case archiveName:
			archiveAsset = a
		case "SHA256SUMS.txt":
			sumsAsset = a
		}
	}
	if archiveAsset == nil || sumsAsset == nil {
		return "", fmt.Errorf("release %s has no archive for %s/%s", targetVer, runtime.GOOS, runtime.GOARCH)
	}
	tmpDir := filepath.Join(l.stateDir, "tmp-"+req.Nonce)
	defer os.RemoveAll(tmpDir)
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return "", err
	}
	writeStage("downloading archive")
	archivePath := filepath.Join(tmpDir, archiveName)
	gotSHA, err := l.gh.DownloadToFile(ctx, archiveAsset.BrowserDownloadURL, archivePath, 256<<20)
	if err != nil {
		return "", err
	}
	writeStage("verifying sha256 checksum")
	sumsPath := filepath.Join(tmpDir, "SHA256SUMS.txt")
	if _, err := l.gh.DownloadToFile(ctx, sumsAsset.BrowserDownloadURL, sumsPath, 4<<20); err != nil {
		return "", err
	}
	sumsRaw, err := os.ReadFile(sumsPath)
	if err != nil {
		return "", err
	}
	sums := parseSHA256Sums(sumsRaw)
	wantSHA, ok := sums[archiveName]
	if !ok || wantSHA == "" {
		return "", fmt.Errorf("checksum entry missing for %s", archiveName)
	}
	if !strings.EqualFold(gotSHA, wantSHA) {
		return "", errors.New("archive sha256 checksum mismatch")
	}
	writeStage("extracting and smoke-testing binary")
	verDir := versionDir(l.stateDir, targetVer)
	if err := os.MkdirAll(verDir, 0o700); err != nil {
		return "", err
	}
	if err := extractBinaryFromTarGz(archivePath, binaryNameFor(runtime.GOOS), binPath); err != nil {
		_ = os.RemoveAll(verDir)
		return "", err
	}
	gotVer, err := l.smokeFn(ctx, binPath)
	if err != nil || gotVer != targetVer {
		_ = os.RemoveAll(verDir)
		return "", fmt.Errorf("smoke version mismatch: got %q want %q", gotVer, targetVer)
	}
	return targetVer, nil
}

func (l *loop) switchAndVerify(ctx context.Context, targetVer, fromVer, nonce string, started int64) {
	if err := writeCurrentPointer(l.stateDir, targetVer); err != nil {
		_ = writeStatusFile(l.stateDir, persistedStatus{
			State: StateFailed, FromVersion: fromVer, ToVersion: targetVer,
			Detail: "write pointer failed: " + err.Error(), StartedAtMs: started, Nonce: nonce,
		})
		return
	}
	l.stopCurrent()
	_ = writeStatusFile(l.stateDir, persistedStatus{
		State: StateApplying, FromVersion: fromVer, ToVersion: targetVer,
		Detail: "starting new child version", StartedAtMs: started, Nonce: nonce,
	})
	startErr := l.startVersion(targetVer)
	var probeErr error
	if startErr != nil {
		probeErr = startErr
	} else {
		probeErr = l.probeHealthy(targetVer)
	}
	if probeErr == nil {
		_ = writeStatusFile(l.stateDir, persistedStatus{
			State: StateSucceeded, FromVersion: fromVer, ToVersion: targetVer,
			Detail: "updated to " + targetVer, StartedAtMs: started, Nonce: nonce,
		})
		l.pruneVersions(targetVer, fromVer)
		return
	}

	_ = writeStatusFile(l.stateDir, persistedStatus{
		State: StateApplying, FromVersion: fromVer, ToVersion: targetVer,
		Detail: "health check failed, rolling back to " + fromVer, StartedAtMs: started, Nonce: nonce,
	})
	l.stopCurrent()
	_ = writeCurrentPointer(l.stateDir, fromVer)
	rbStartErr := l.startVersion(fromVer)
	rbProbeErr := error(nil)
	if rbStartErr != nil {
		rbProbeErr = rbStartErr
	} else {
		rbProbeErr = l.probeHealthy(fromVer)
	}
	if rbProbeErr == nil {
		_ = writeStatusFile(l.stateDir, persistedStatus{
			State: StateRolledBack, FromVersion: fromVer, ToVersion: targetVer,
			Detail: "rolled back to " + fromVer + " (" + probeErr.Error() + ")", StartedAtMs: started, Nonce: nonce,
		})
		l.pruneVersions(fromVer)
		return
	}
	_ = writeStatusFile(l.stateDir, persistedStatus{
		State: StateFailed, FromVersion: fromVer, ToVersion: targetVer,
		Detail: "update failed (" + probeErr.Error() + ") and rollback failed (" + rbProbeErr.Error() + ")", StartedAtMs: started, Nonce: nonce,
	})
}

func (l *loop) stopCurrent() {
	if l.current == nil {
		return
	}
	h := l.current
	l.current = nil
	ctx, cancel := context.WithTimeout(context.Background(), l.cfg.StopTimeout)
	defer cancel()
	l.stopChildHandle(ctx, h)
}

func (l *loop) stopChildHandle(ctx context.Context, h ChildHandle) {
	if h == nil {
		return
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, l.stopURL, bytes.NewReader(nil))
	req.Header.Set("X-Supervisor-Token", l.token)
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err == nil && resp != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		resp.Body.Close()
	}
	select {
	case <-h.Done():
		return
	case <-ctx.Done():
	}
	_ = h.ForceKill()
	select {
	case <-h.Done():
	case <-time.After(3 * time.Second):
	}
}

func (l *loop) probeHealthy(ver string) error {
	if l.cfg.Hooks.ProbeHealth != nil {
		return l.cfg.Hooks.ProbeHealth(context.Background(), ver)
	}
	ctx, cancel := context.WithTimeout(context.Background(), l.cfg.HealthTimeout)
	defer cancel()
	client := &http.Client{Timeout: 2 * time.Second}
	for {
		if l.current != nil {
			select {
			case <-l.current.Done():
				return errors.New("child exited before becoming healthy")
			default:
			}
		}
		if healthyNow(client, l.baseURL, ver) {
			return nil
		}
		if !sleepCtx(ctx, 250*time.Millisecond) {
			return errors.New("health check timed out")
		}
	}
}

func healthyNow(client *http.Client, base, wantVer string) bool {
	rctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, base+"/readyz", nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	req2, err := http.NewRequestWithContext(rctx, http.MethodGet, base+"/healthz", nil)
	if err != nil {
		return false
	}
	resp2, err := client.Do(req2)
	if err != nil {
		return false
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		return false
	}
	var m map[string]any
	if err := json.NewDecoder(io.LimitReader(resp2.Body, 1<<20)).Decode(&m); err != nil {
		return false
	}
	v, _ := m["version"].(string)
	return normalizeVersion(v) == normalizeVersion(wantVer)
}

func (l *loop) pruneVersions(keep ...string) {
	keepSet := map[string]bool{}
	for _, k := range keep {
		keepSet[normalizeVersion(k)] = true
	}
	entries, err := os.ReadDir(l.versionsDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !validVersion(e.Name()) {
			continue
		}
		if keepSet[normalizeVersion(e.Name())] {
			continue
		}
		_ = os.RemoveAll(filepath.Join(l.versionsDir, e.Name()))
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
