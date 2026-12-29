package supervisor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultStartupTimeout      = 45 * time.Second
	defaultStopGrace           = 10 * time.Second
	defaultProbeInterval       = 500 * time.Millisecond
	defaultWindowDuration      = 10 * time.Minute
	defaultMaxRestartsInWindow = 5
	defaultRestartBackoff      = 200 * time.Millisecond
	defaultLogLines            = 200
	maxStoredLogLine           = 2048
	readinessHTTPTimeout       = 2 * time.Second
)

// Config configures a Supervisor. Zero values are filled with safe defaults.
type Config struct {
	// Mode defaults to ModeExternal, which never spawns or kills processes.
	Mode Mode
	// KimiBinary defaults to "kimi".
	KimiBinary string
	// Port defaults to 58627.
	Port int
	// Host defaults to "127.0.0.1" and must be a loopback address unless
	// AllowNonLoopbackHost is set.
	Host string
	// ExtraArgs are appended after the standard "kimi web ..." arguments.
	ExtraArgs []string
	// ExtraEnv is merged over the inherited environment (ExtraEnv wins).
	ExtraEnv []string
	// KimiHomeDir locates server.token. If empty it is read from
	// ExtraEnv KIMI_CODE_HOME, falling back to $HOME/.kimi-code.
	KimiHomeDir string
	// TokenPath explicitly overrides the derived server.token location.
	TokenPath string
	// StartupTimeout defaults to 45s.
	StartupTimeout time.Duration
	// StopGrace defaults to 10s before escalating SIGTERM to SIGKILL.
	StopGrace time.Duration
	// ProbeInterval defaults to 500ms.
	ProbeInterval time.Duration
	// MaxRestartsInWindow defaults to 5. Exceeding it inside WindowDuration
	// opens the circuit breaker (StateFused).
	MaxRestartsInWindow int
	// WindowDuration defaults to 10 minutes.
	WindowDuration time.Duration
	// AutoRestart controls whether unexpected remote crashes are restarted
	// automatically. Defaults to false (crash only updates state + callback).
	AutoRestart bool
	// RestartBackoff is the delay between an unexpected exit and an automatic
	// restart. Defaults to 200ms.
	RestartBackoff time.Duration
	// AllowNonLoopbackHost opts into binding a non-loopback Host.
	AllowNonLoopbackHost bool
	// Logger defaults to slog.Default(). Token values are never logged.
	Logger *slog.Logger
	// BusyChecker reports busy sessions for Restart busy protection.
	BusyChecker func(ctx context.Context) (int, error)
	// OnExit is invoked after each child exit (expected or not).
	OnExit func(ExitInfo)
	// CommandFactory overrides command construction (used by tests). The
	// returned *exec.Cmd must not be bound to a short-lived request context.
	CommandFactory func(ctx context.Context, cfg Config) *exec.Cmd
}

// Supervisor manages the lifecycle of a single kimi web process.
type Supervisor struct {
	cfg    Config
	logger *slog.Logger
	client *http.Client

	tokenPath string
	childEnv  []string

	// opMu serializes lifecycle operations; TryLock rejects concurrent callers
	// with ErrOperationInProgress.
	opMu sync.Mutex

	// mu guards all mutable state below. Never call cmd.Wait or perform HTTP
	// I/O while holding mu (or any lock); I/O and state updates are separated.
	mu             sync.RWMutex
	state          State
	pid            int
	startedAt      time.Time
	lastExitReason string
	lastError      string
	ready          bool
	tokenLoaded    bool
	token          []byte
	restartTimes   []time.Time
	fused          bool
	proc           *childProc
	userStopped    bool
	adopted        bool
	autoPending    bool
	monitorRunning bool

	logs *logRing

	baseCtx    context.Context
	baseCancel context.CancelFunc

	closeOnce sync.Once
	closeCh   chan struct{}

	wgMu   sync.Mutex
	wg     sync.WaitGroup
	closed bool // guarded by wgMu
}

type childProc struct {
	cmd       *exec.Cmd
	pid       int
	done      chan struct{}
	logWriter *logWriter
}

// New validates cfg, applies defaults and returns a ready Supervisor.
func New(cfg Config) (*Supervisor, error) {
	if cfg.Mode == "" {
		cfg.Mode = ModeExternal
	}
	switch cfg.Mode {
	case ModeManaged, ModeExternal, ModeAdopt:
	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrInvalidConfig, cfg.Mode)
	}
	if cfg.KimiBinary == "" {
		cfg.KimiBinary = "kimi"
	}
	if cfg.Port == 0 {
		cfg.Port = 58627
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return nil, fmt.Errorf("%w: port %d out of range 1..65535", ErrInvalidConfig, cfg.Port)
	}
	if cfg.Host == "" {
		cfg.Host = "127.0.0.1"
	}
	if !isLoopbackHost(cfg.Host) && !cfg.AllowNonLoopbackHost {
		return nil, fmt.Errorf("%w: host %q is not loopback (set AllowNonLoopbackHost to override)", ErrInvalidConfig, cfg.Host)
	}
	if cfg.StartupTimeout < 0 {
		return nil, fmt.Errorf("%w: StartupTimeout must be non-negative", ErrInvalidConfig)
	}
	if cfg.StartupTimeout == 0 {
		cfg.StartupTimeout = defaultStartupTimeout
	}
	if cfg.StopGrace < 0 {
		return nil, fmt.Errorf("%w: StopGrace must be non-negative", ErrInvalidConfig)
	}
	if cfg.StopGrace == 0 {
		cfg.StopGrace = defaultStopGrace
	}
	if cfg.ProbeInterval < 0 {
		return nil, fmt.Errorf("%w: ProbeInterval must be non-negative", ErrInvalidConfig)
	}
	if cfg.ProbeInterval == 0 {
		cfg.ProbeInterval = defaultProbeInterval
	}
	if cfg.MaxRestartsInWindow < 0 {
		return nil, fmt.Errorf("%w: MaxRestartsInWindow must be non-negative", ErrInvalidConfig)
	}
	if cfg.MaxRestartsInWindow == 0 {
		cfg.MaxRestartsInWindow = defaultMaxRestartsInWindow
	}
	if cfg.WindowDuration < 0 {
		return nil, fmt.Errorf("%w: WindowDuration must be non-negative", ErrInvalidConfig)
	}
	if cfg.WindowDuration == 0 {
		cfg.WindowDuration = defaultWindowDuration
	}
	if cfg.RestartBackoff < 0 {
		return nil, fmt.Errorf("%w: RestartBackoff must be non-negative", ErrInvalidConfig)
	}
	if cfg.RestartBackoff == 0 {
		cfg.RestartBackoff = defaultRestartBackoff
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.CommandFactory == nil {
		cfg.CommandFactory = defaultCommand
	}
	tokenPath, err := resolveTokenPath(cfg)
	if err != nil {
		return nil, err
	}

	extraEnv := append([]string(nil), cfg.ExtraEnv...)
	if cfg.KimiHomeDir != "" && !envSliceHasKey(extraEnv, "KIMI_CODE_HOME") {
		extraEnv = append(extraEnv, "KIMI_CODE_HOME="+cfg.KimiHomeDir)
	}
	childEnv := mergedEnv(os.Environ(), extraEnv)

	baseCtx, baseCancel := context.WithCancel(context.Background())
	s := &Supervisor{
		cfg:        cfg,
		logger:     cfg.Logger,
		client:     &http.Client{Timeout: readinessHTTPTimeout, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}},
		tokenPath:  tokenPath,
		childEnv:   childEnv,
		state:      StateStopped,
		logs:       newLogRing(defaultLogLines),
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		closeCh:    make(chan struct{}),
	}
	return s, nil
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return ip.IsLoopback()
}

func resolveTokenPath(cfg Config) (string, error) {
	if cfg.TokenPath != "" {
		return cfg.TokenPath, nil
	}
	home := cfg.KimiHomeDir
	if home == "" {
		for _, kv := range cfg.ExtraEnv {
			if k, v, ok := strings.Cut(kv, "="); ok && k == "KIMI_CODE_HOME" && v != "" {
				home = v
				break
			}
		}
	}
	if home == "" {
		uh, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("supervisor: resolve home dir: %w", err)
		}
		home = filepath.Join(uh, ".kimi-code")
	}
	return filepath.Join(home, "server.token"), nil
}

func envSliceHasKey(env []string, key string) bool {
	for _, kv := range env {
		if k, _, ok := strings.Cut(kv, "="); ok && k == key {
			return true
		}
	}
	return false
}

func mergedEnv(base, extra []string) []string {
	override := make(map[string]bool, len(extra))
	for _, kv := range extra {
		if k, _, ok := strings.Cut(kv, "="); ok {
			override[k] = true
		}
	}
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		if k, _, ok := strings.Cut(kv, "="); ok && override[k] {
			continue
		}
		out = append(out, kv)
	}
	return append(out, extra...)
}

// defaultCommand builds the standard managed launch command for kimi web.
func defaultCommand(ctx context.Context, cfg Config) *exec.Cmd {
	args := []string{
		"web",
		"--port", strconv.Itoa(cfg.Port),
		"--host", cfg.Host,
		"--no-open",
		"--log-level", "warn",
	}
	args = append(args, cfg.ExtraArgs...)
	return exec.CommandContext(ctx, cfg.KimiBinary, args...)
}

func (s *Supervisor) baseURL() string {
	return "http://" + net.JoinHostPort(s.cfg.Host, strconv.Itoa(s.cfg.Port))
}

// Status returns a consistent snapshot without performing any I/O.
func (s *Supervisor) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cutoff := time.Now().Add(-s.cfg.WindowDuration)
	count := 0
	for _, t := range s.restartTimes {
		if !t.Before(cutoff) {
			count++
		}
	}
	return Status{
		State:              s.state,
		Mode:               s.cfg.Mode,
		PID:                s.pid,
		Port:               s.cfg.Port,
		StartedAt:          s.startedAt,
		LastExitReason:     s.lastExitReason,
		RestartCountWindow: count,
		Fused:              s.fused,
		ServerTokenLoaded:  s.tokenLoaded,
		Ready:              s.ready,
		LastError:          s.lastError,
	}
}

// Token returns the current server token, hot-reloading it from disk when the
// token file changed (e.g. after rotate-token). It never logs the token.
func (s *Supervisor) Token() string {
	if tok, err := readTokenFile(s.tokenPath); err == nil && tok != "" {
		s.mu.Lock()
		if string(s.token) != tok {
			s.token = []byte(tok)
		}
		s.mu.Unlock()
		return tok
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return string(s.token)
}

// Logs returns up to tail most recent sanitized child log lines.
func (s *Supervisor) Logs(tail int) []string {
	return s.logs.tail(tail)
}

// Start brings up the upstream according to the configured mode.
//
//   - external: probes the external endpoint; never spawns or kills processes.
//   - adopt: adopts a healthy existing endpoint, otherwise starts a managed child.
//   - managed: spawns and probes a managed child (idempotent when already running).
func (s *Supervisor) Start(ctx context.Context) error {
	if !s.opMu.TryLock() {
		return ErrOperationInProgress
	}
	defer s.opMu.Unlock()

	if s.isClosed() {
		return errors.New("supervisor: closed")
	}
	mode := s.cfg.Mode

	switch mode {
	case ModeExternal:
		return s.startExternal(ctx)
	case ModeAdopt:
		if s.adoptedHealthy(ctx) {
			return nil
		}
		return s.startManaged(ctx, true, nil)
	default:
		return s.startManaged(ctx, true, nil)
	}
}

func (s *Supervisor) startExternal(ctx context.Context) error {
	s.mu.Lock()
	s.userStopped = false
	s.state = StateExternal
	s.ready = false
	s.pid = 0
	s.adopted = true
	s.lastError = ""
	s.mu.Unlock()

	s.probeExternalOnce(ctx)
	s.startExternalMonitor()
	return nil
}

// adoptedHealthy checks whether an existing healthy endpoint can be adopted.
// It also verifies the port is not occupied by an unrelated process; in adopt
// mode an occupied but unhealthy port is reported as an explicit error rather
// than killed.
func (s *Supervisor) adoptedHealthy(ctx context.Context) bool {
	token, err := readTokenFile(s.tokenPath)
	if err != nil || token == "" {
		// No token to authenticate against an existing instance; if the port
		// is occupied we cannot safely take it over.
		if err := s.checkPortFree(); err != nil {
			s.setLastError(err.Error())
		}
		return false
	}
	s.mu.Lock()
	s.token = []byte(token)
	s.tokenLoaded = true
	s.mu.Unlock()
	probeCtx, cancel := context.WithTimeout(ctx, readinessHTTPTimeout)
	defer cancel()
	if err := s.checkReadiness(probeCtx, token); err != nil {
		if perr := s.checkPortFree(); perr != nil {
			s.setLastError(perr.Error())
		}
		return false
	}
	s.mu.Lock()
	s.state = StateExternal
	s.ready = true
	s.pid = 0
	s.adopted = true
	s.lastError = ""
	s.userStopped = false
	s.mu.Unlock()
	s.startExternalMonitor()
	return true
}

func (s *Supervisor) setLastError(msg string) {
	s.mu.Lock()
	s.lastError = sanitizeLogLine(msg, "")
	s.mu.Unlock()
}

func (s *Supervisor) probeExternalOnce(ctx context.Context) {
	token, err := readTokenFile(s.tokenPath)
	if err == nil && token != "" {
		s.mu.Lock()
		if string(s.token) != token {
			s.token = []byte(token)
		}
		s.tokenLoaded = true
		s.mu.Unlock()
	} else {
		s.mu.RLock()
		token = string(s.token)
		s.mu.RUnlock()
	}
	var probeErr error
	if token == "" {
		probeErr = errors.New("server token not available")
	} else {
		probeCtx, cancel := context.WithTimeout(ctx, readinessHTTPTimeout)
		probeErr = s.checkReadiness(probeCtx, token)
		cancel()
	}
	s.mu.Lock()
	if s.state == StateExternal {
		if probeErr == nil {
			s.ready = true
			s.lastError = ""
		} else {
			s.ready = false
			s.lastError = sanitizeLogLine("external probe failed: "+probeErr.Error(), token)
		}
	}
	s.mu.Unlock()
}

func (s *Supervisor) startExternalMonitor() {
	s.mu.Lock()
	if s.monitorRunning {
		s.mu.Unlock()
		return
	}
	s.monitorRunning = true
	s.mu.Unlock()
	if !s.goTracked(func() {
		defer func() {
			s.mu.Lock()
			s.monitorRunning = false
			s.mu.Unlock()
		}()
		s.externalMonitorLoop()
	}) {
		s.mu.Lock()
		s.monitorRunning = false
		s.mu.Unlock()
	}
}

func (s *Supervisor) externalMonitorLoop() {
	interval := s.cfg.ProbeInterval
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.closeCh:
			return
		case <-s.baseCtx.Done():
			return
		case <-ticker.C:
			s.mu.RLock()
			active := s.state == StateExternal
			s.mu.RUnlock()
			if !active {
				return
			}
			s.probeExternalOnce(s.baseCtx)
		}
	}
}

// startManaged spawns and probes a managed child. Caller must hold opMu.
func (s *Supervisor) startManaged(ctx context.Context, manual bool, onStage func(stage, detail string)) error {
	if s.isClosed() {
		return errors.New("supervisor: closed")
	}
	s.mu.Lock()
	if s.proc != nil && s.state == StateRunning && s.ready {
		s.mu.Unlock()
		return nil
	}
	if manual {
		// Manual start clears the circuit breaker window.
		s.fused = false
		s.restartTimes = nil
	}
	s.userStopped = false
	s.mu.Unlock()

	if err := s.checkPortFree(); err != nil {
		s.setLastError(err.Error())
		s.mu.Lock()
		s.state = StateStopped
		s.ready = false
		s.mu.Unlock()
		return err
	}

	if onStage != nil {
		onStage("starting", "spawning kimi web")
	}
	p, err := s.spawn(ctx)
	if err != nil {
		s.setLastError(err.Error())
		s.mu.Lock()
		s.state = StateStopped
		s.ready = false
		s.mu.Unlock()
		return err
	}
	if onStage != nil {
		onStage("probing", fmt.Sprintf("waiting for readiness on port %d", s.cfg.Port))
	}

	err = s.waitReady(ctx, p, onStage)
	if err != nil {
		s.setLastError(err.Error())
		s.mu.Lock()
		s.state = StateStopped
		s.ready = false
		s.mu.Unlock()
		return err
	}
	return nil
}

func (s *Supervisor) checkPortFree() error {
	addr := net.JoinHostPort(s.cfg.Host, strconv.Itoa(s.cfg.Port))
	conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return nil
	}
	_ = conn.Close()
	return fmt.Errorf("supervisor: port %s is already in use; refusing to kill an unverified process", addr)
}

func (s *Supervisor) spawn(ctx context.Context) (*childProc, error) {
	cmd := s.cfg.CommandFactory(s.baseCtx, s.cfg)
	if cmd == nil {
		return nil, errors.New("supervisor: command factory returned nil")
	}
	if cmd.SysProcAttr == nil {
		configureProcessGroup(cmd)
	}
	lw := newLogWriter(s.logs, s.currentTokenForRedaction)
	if cmd.Stdout == nil {
		cmd.Stdout = lw
	}
	if cmd.Stderr == nil {
		cmd.Stderr = lw
	}
	if cmd.Env == nil {
		cmd.Env = append([]string(nil), s.childEnv...)
	} else {
		cmd.Env = mergedEnv(cmd.Env, s.cfg.ExtraEnv)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("supervisor: start %s: %w", s.cfg.KimiBinary, err)
	}
	p := &childProc{
		cmd:       cmd,
		pid:       cmd.Process.Pid,
		done:      make(chan struct{}),
		logWriter: lw,
	}
	s.mu.Lock()
	s.proc = p
	s.adopted = false
	s.pid = p.pid
	s.state = StateStarting
	s.ready = false
	s.tokenLoaded = false
	s.lastError = ""
	s.startedAt = time.Now()
	s.mu.Unlock()

	if !s.goTracked(func() { s.waitChild(p) }) {
		// Supervisor closed concurrently: kill and reap the child we just spawned.
		_ = terminateGroup(p.pid, false)
		_ = cmd.Wait()
		if p.logWriter != nil {
			p.logWriter.Flush()
		}
		s.mu.Lock()
		if s.proc == p {
			s.proc = nil
			s.pid = 0
		}
		s.state = StateStopped
		s.ready = false
		s.mu.Unlock()
		close(p.done)
		return nil, errors.New("supervisor: closed during spawn")
	}
	return p, nil
}

func (s *Supervisor) currentTokenForRedaction() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return string(s.token)
}

// waitChild is the single reaper goroutine for p: it calls cmd.Wait exactly
// once and then finalizes exit state before signalling p.done.
func (s *Supervisor) waitChild(p *childProc) {
	err := p.cmd.Wait()
	if p.logWriter != nil {
		p.logWriter.Flush()
	}

	s.mu.Lock()
	if s.proc == p {
		s.proc = nil
		s.pid = 0
		s.ready = false
	} else {
		// Still record the exit reason even if superseded.
		s.lastExitReason = describeExit(p.cmd, err)
		s.mu.Unlock()
		close(p.done)
		return
	}
	prev := s.state
	s.lastExitReason = describeExit(p.cmd, err)
	expected := prev == StateStopping || prev == StateRestarting
	if prev == StateRunning || prev == StateStarting {
		s.state = StateStopped
	}
	crash := prev == StateRunning && !expected
	autoRestart := false
	if crash {
		s.recordCrashLocked()
		if s.cfg.AutoRestart && !s.fused && !s.userStopped {
			autoRestart = true
		}
	}
	info := buildExitInfo(p, err, expected)
	s.mu.Unlock()

	// Run OnExit before closing p.done so callers unblocked by Stop()/awaitDone()
	// observe a completed OnExit callback (p.done is unexported, callbacks cannot
	// wait on it, and supervisor lifecycle ops use TryLock so they never deadlock).
	s.safeNotifyExit(info)
	close(p.done)

	if autoRestart {
		s.scheduleAutoRestart()
	}
}

func (s *Supervisor) recordCrashLocked() {
	now := time.Now()
	cutoff := now.Add(-s.cfg.WindowDuration)
	kept := s.restartTimes[:0]
	for _, t := range s.restartTimes {
		if !t.Before(cutoff) {
			kept = append(kept, t)
		}
	}
	s.restartTimes = append(kept, now)
	if len(s.restartTimes) > s.cfg.MaxRestartsInWindow {
		s.fused = true
		s.state = StateFused
	}
}

func describeExit(cmd *exec.Cmd, err error) string {
	var ps *os.ProcessState
	if cmd != nil {
		ps = cmd.ProcessState
	}
	code, sig := exitCodeAndSignal(ps)
	switch {
	case sig != "":
		return "signal " + sig
	case ps != nil:
		return fmt.Sprintf("exit code %d", code)
	case err != nil:
		return sanitizeLogLine(err.Error(), "")
	default:
		return "exited"
	}
}

func buildExitInfo(p *childProc, err error, expected bool) ExitInfo {
	info := ExitInfo{PID: p.pid, Expected: expected, Reason: describeExit(p.cmd, err)}
	code, sig := exitCodeAndSignal(p.cmd.ProcessState)
	info.ExitCode = code
	info.Signal = sig
	return info
}

func (s *Supervisor) scheduleAutoRestart() {
	if s.isClosed() {
		return
	}
	s.mu.Lock()
	if s.autoPending || s.fused || s.userStopped {
		s.mu.Unlock()
		return
	}
	s.autoPending = true
	backoff := s.cfg.RestartBackoff
	s.mu.Unlock()

	if !s.goTracked(func() {
		defer func() {
			s.mu.Lock()
			s.autoPending = false
			s.mu.Unlock()
		}()
		timer := time.NewTimer(backoff)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-s.closeCh:
			return
		case <-s.baseCtx.Done():
			return
		}
		if !s.opMu.TryLock() {
			return
		}
		defer s.opMu.Unlock()
		s.mu.Lock()
		skip := s.fused || s.userStopped || s.proc != nil || s.state == StateRunning || s.state == StateStarting || s.state == StateStopping || s.state == StateRestarting
		s.mu.Unlock()
		if skip || s.isClosed() {
			return
		}
		if skip {
			return
		}
		_ = s.startManaged(s.baseCtx, false, nil)
	}) {
		s.mu.Lock()
		s.autoPending = false
		s.mu.Unlock()
	}
}

func (s *Supervisor) waitReady(ctx context.Context, p *childProc, onStage func(stage, detail string)) error {
	deadline := time.Now().Add(s.cfg.StartupTimeout)
	interval := s.cfg.ProbeInterval
	for {
		select {
		case <-p.done:
			return fmt.Errorf("supervisor: child exited during startup: %s%s", s.exitSummary(), logTailSummary(s.logs.tail(10)))
		default:
		}
		if err := ctx.Err(); err != nil {
			s.cleanupAfterStartupFailure(p)
			return err
		}
		select {
		case <-s.closeCh:
			s.cleanupAfterStartupFailure(p)
			return errors.New("supervisor: closed during startup")
		default:
		}

		token, terr := readTokenFile(s.tokenPath)
		if terr == nil && token != "" {
			s.mu.Lock()
			if string(s.token) != token {
				s.token = []byte(token)
			}
			s.tokenLoaded = true
			s.mu.Unlock()

			probeCtx, cancel := context.WithTimeout(ctx, readinessHTTPTimeout)
			err := s.checkReadiness(probeCtx, token)
			cancel()
			if err == nil {
				s.mu.Lock()
				if s.proc == p {
					s.state = StateRunning
					s.ready = true
					s.lastError = ""
					s.startedAt = time.Now()
					s.mu.Unlock()
					if onStage != nil {
						onStage("ready", fmt.Sprintf("kimi web ready on port %d", s.cfg.Port))
					}
					return nil
				}
				s.mu.Unlock()
				return fmt.Errorf("supervisor: child exited during startup: %s", s.exitSummary())
			}
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			s.cleanupAfterStartupFailure(p)
			return fmt.Errorf("%w after %s: %s%s", ErrStartupTimeout, s.cfg.StartupTimeout, s.exitSummary(), logTailSummary(s.logs.tail(10)))
		}
		wait := interval
		if remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			s.cleanupAfterStartupFailure(p)
			return ctx.Err()
		case <-p.done:
			timer.Stop()
		case <-s.closeCh:
			timer.Stop()
			s.cleanupAfterStartupFailure(p)
			return errors.New("supervisor: closed during startup")
		}
	}
}

func (s *Supervisor) exitSummary() string {
	s.mu.RLock()
	reason := s.lastExitReason
	s.mu.RUnlock()
	if reason == "" {
		reason = "exited"
	}
	return reason
}

func logTailSummary(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	if len(lines) > 10 {
		lines = lines[len(lines)-10:]
	}
	return " | stderr tail: " + strings.Join(lines, " | ")
}

// cleanupAfterStartupFailure terminates a process that failed to become ready
// and waits for it to be reaped, bounded by a short grace period.
func (s *Supervisor) cleanupAfterStartupFailure(p *childProc) {
	select {
	case <-p.done:
		return
	default:
	}
	_ = terminateGroup(p.pid, true)
	grace := s.cfg.StopGrace
	if grace > 2*time.Second {
		grace = 2 * time.Second
	}
	timer := time.NewTimer(grace)
	select {
	case <-p.done:
		timer.Stop()
		return
	case <-timer.C:
	}
	_ = terminateGroup(p.pid, false)
	select {
	case <-p.done:
	case <-time.After(5 * time.Second):
	}
}

// Stop stops a managed child or detaches from an external endpoint.
// force=true skips the graceful SIGTERM phase and kills immediately.
func (s *Supervisor) Stop(ctx context.Context, force bool) error {
	if !s.opMu.TryLock() {
		return ErrOperationInProgress
	}
	defer s.opMu.Unlock()
	return s.stopLocked(ctx, force)
}

func (s *Supervisor) stopLocked(ctx context.Context, force bool) error {
	s.mu.Lock()
	p := s.proc
	if p == nil {
		// External / adopted / already stopped: never signal any process.
		if s.state != StateStopped {
			s.state = StateStopped
		}
		s.ready = false
		s.pid = 0
		s.userStopped = true
		s.mu.Unlock()
		return nil
	}
	s.userStopped = true
	s.state = StateStopping
	s.ready = false
	s.mu.Unlock()

	if force {
		_ = terminateGroup(p.pid, false)
		if err := s.awaitDone(ctx, p, 5*time.Second); err != nil {
			s.finishStop(p)
			return fmt.Errorf("supervisor: process did not exit after SIGKILL: %w", err)
		}
		s.finishStop(p)
		return nil
	}

	_ = terminateGroup(p.pid, true)
	timer := time.NewTimer(s.cfg.StopGrace)
	select {
	case <-p.done:
		timer.Stop()
	case <-ctx.Done():
		timer.Stop()
		_ = terminateGroup(p.pid, false)
		_ = s.awaitDone(context.Background(), p, 2*time.Second)
		s.finishStop(p)
		return ctx.Err()
	case <-timer.C:
		_ = terminateGroup(p.pid, false)
		if err := s.awaitDone(ctx, p, 5*time.Second); err != nil {
			s.finishStop(p)
			return fmt.Errorf("supervisor: process did not exit after SIGKILL: %w", err)
		}
	}
	s.finishStop(p)
	return nil
}

func (s *Supervisor) awaitDone(ctx context.Context, p *childProc, max time.Duration) error {
	if max > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, max)
		defer cancel()
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Supervisor) finishStop(p *childProc) {
	s.mu.Lock()
	if s.proc == p {
		s.proc = nil
		s.pid = 0
	}
	s.state = StateStopped
	s.ready = false
	s.tokenLoaded = false
	s.token = nil
	s.mu.Unlock()
}

// RestartOptions controls a graceful restart.
type RestartOptions struct {
	// Force bypasses BusyChecker protection.
	Force bool
	// OnStage receives progress callbacks: stopping, starting, probing, ready.
	OnStage func(stage string, detail string)
}

// Restart gracefully restarts a managed child.
func (s *Supervisor) Restart(ctx context.Context, opts RestartOptions) error {
	if !s.opMu.TryLock() {
		return ErrOperationInProgress
	}
	defer s.opMu.Unlock()

	emit := func(stage, detail string) {
		if opts.OnStage != nil {
			opts.OnStage(stage, detail)
		}
	}

	if s.cfg.BusyChecker != nil {
		count, err := s.cfg.BusyChecker(ctx)
		if err != nil {
			return fmt.Errorf("supervisor: busy check failed: %w", err)
		}
		if count > 0 && !opts.Force {
			return &BusyError{BusyCount: count}
		}
	}

	s.mu.RLock()
	hasProc := s.proc != nil
	adopted := s.adopted
	mode := s.cfg.Mode
	s.mu.RUnlock()
	if !hasProc && (mode == ModeExternal || (mode == ModeAdopt && adopted)) {
		return ErrExternalManaged
	}

	emit("stopping", "stopping managed process")
	if err := s.stopLocked(ctx, false); err != nil {
		return err
	}

	s.mu.Lock()
	s.fused = false
	s.restartTimes = nil
	s.userStopped = false
	s.state = StateRestarting
	s.ready = false
	s.mu.Unlock()

	emit("starting", "starting new process")
	err := s.startManaged(ctx, true, func(stage, detail string) {
		switch stage {
		case "probing":
			emit("probing", detail)
		case "ready":
			emit("ready", detail)
		}
	})
	if err != nil {
		return err
	}
	return nil
}

// ResetCircuit clears the circuit breaker and crash window so manual starts
// are allowed again.
func (s *Supervisor) ResetCircuit(ctx context.Context) error {
	if !s.opMu.TryLock() {
		return ErrOperationInProgress
	}
	defer s.opMu.Unlock()
	s.mu.Lock()
	s.restartTimes = nil
	s.fused = false
	if s.state == StateFused {
		s.state = StateStopped
	}
	s.lastError = ""
	s.mu.Unlock()
	return nil
}

// Close stops the supervisor, cancels background work and waits for all
// tracked goroutines to exit. It is idempotent.
func (s *Supervisor) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.wgMu.Lock()
		s.closed = true
		s.wgMu.Unlock()
		close(s.closeCh)
	})
	// Block until any in-flight lifecycle operation releases opMu so we never
	// leave a freshly spawned child behind.
	s.opMu.Lock()
	stopErr := s.stopLocked(ctx, false)
	s.opMu.Unlock()
	s.baseCancel()
	s.wg.Wait()
	return stopErr
}

func (s *Supervisor) isClosed() bool {
	s.wgMu.Lock()
	defer s.wgMu.Unlock()
	return s.closed
}

func (s *Supervisor) goTracked(fn func()) bool {
	s.wgMu.Lock()
	if s.closed {
		s.wgMu.Unlock()
		return false
	}
	s.wg.Add(1)
	s.wgMu.Unlock()
	go func() {
		defer s.wg.Done()
		fn()
	}()
	return true
}

func (s *Supervisor) checkReadiness(ctx context.Context, token string) error {
	return checkReadinessWithClient(ctx, s.client, s.baseURL(), token)
}

// CheckLiveness dials 127.0.0.1:<port>; a successful TCP connect means alive.
func CheckLiveness(ctx context.Context, port int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	dialCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	d := net.Dialer{}
	conn, err := d.DialContext(dialCtx, "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("liveness probe: %w", err)
	}
	_ = conn.Close()
	return nil
}

var probeClient = &http.Client{
	Timeout:   readinessHTTPTimeout,
	Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true},
}

// CheckReadiness performs GET <baseURL>/api/v1/meta with a Bearer token and
// succeeds only on HTTP 200. Proxy is disabled to avoid hijacking loopback.
func CheckReadiness(ctx context.Context, baseURL, token string) error {
	return checkReadinessWithClient(ctx, probeClient, baseURL, token)
}

func checkReadinessWithClient(ctx context.Context, client *http.Client, baseURL, token string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(ctx, readinessHTTPTimeout)
	defer cancel()
	url := strings.TrimRight(baseURL, "/") + "/api/v1/meta"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("readiness probe: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("readiness probe: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("readiness probe: unexpected status %d", resp.StatusCode)
	}
	return nil
}

// WaitTokenReadable polls tokenPath until it contains a non-empty token or the
// timeout elapses. Group/other readable permissions are fixed to 0600.
func WaitTokenReadable(ctx context.Context, tokenPath string, timeout time.Duration) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = defaultStartupTimeout
	}
	deadline := time.Now().Add(timeout)
	for {
		if tok, err := readTokenFile(tokenPath); err == nil && tok != "" {
			return tok, nil
		}
		if !time.Now().Before(deadline) {
			return "", fmt.Errorf("supervisor: token file %s not readable within %s", tokenPath, timeout)
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()
		case <-timer.C:
		}
	}
}

func readTokenFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("token path %s is a directory", path)
	}
	if info.Mode().Perm()&0o077 != 0 {
		_ = os.Chmod(path, 0o600)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("token file is empty")
	}
	return tok, nil
}

// --- bounded log ring buffer ---

type logRing struct {
	mu    sync.Mutex
	lines []string
	max   int
}

func newLogRing(max int) *logRing {
	if max <= 0 {
		max = defaultLogLines
	}
	return &logRing{max: max}
}

func (r *logRing) append(line string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, line)
	if len(r.lines) > r.max {
		copy(r.lines, r.lines[len(r.lines)-r.max:])
		r.lines = r.lines[:r.max]
	}
}

func (r *logRing) tail(n int) []string {
	if n <= 0 {
		n = defaultLogLines
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > len(r.lines) {
		n = len(r.lines)
	}
	out := make([]string, n)
	copy(out, r.lines[len(r.lines)-n:])
	return out
}

type logWriter struct {
	mu     sync.Mutex
	buf    []byte
	ring   *logRing
	secret func() string
}

func newLogWriter(ring *logRing, secret func() string) *logWriter {
	return &logWriter{ring: ring, secret: secret}
}

func (w *logWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		idx := bytes.IndexByte(w.buf, '\n')
		if idx < 0 {
			break
		}
		line := string(w.buf[:idx])
		w.buf = w.buf[idx+1:]
		w.ring.append(sanitizeLogLine(line, w.currentSecret()))
	}
	if len(w.buf) > maxStoredLogLine {
		w.ring.append(sanitizeLogLine(string(w.buf), w.currentSecret()))
		w.buf = w.buf[:0]
	}
	return len(p), nil
}

func (w *logWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buf) > 0 {
		w.ring.append(sanitizeLogLine(string(w.buf), w.currentSecret()))
		w.buf = w.buf[:0]
	}
}

func (w *logWriter) currentSecret() string {
	if w.secret == nil {
		return ""
	}
	return w.secret()
}

var (
	tokenAssignRe = regexp.MustCompile(`(?i)(token\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,&"']+)`)
	bearerRe      = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}`)
)

func sanitizeLogLine(line, secret string) string {
	if len(line) > maxStoredLogLine {
		line = line[:maxStoredLogLine] + "...(truncated)"
	}
	line = strings.ReplaceAll(line, "\r", "")
	line = tokenAssignRe.ReplaceAllString(line, "${1}[REDACTED]")
	line = bearerRe.ReplaceAllString(line, "${1}[REDACTED]")
	if secret != "" {
		line = strings.ReplaceAll(line, secret, "[REDACTED]")
	}
	return line
}

func (s *Supervisor) safeNotifyExit(info ExitInfo) {
	if s.cfg.OnExit == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("supervisor: OnExit callback panicked", "panic", r)
		}
	}()
	s.cfg.OnExit(info)
}
