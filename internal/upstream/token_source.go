package upstream

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"
)

// TokenProvider supplies the bearer token used for upstream requests.
type TokenProvider interface {
	Token() (string, error)
}

// ReloadableTokenProvider is implemented by token sources that can force a
// re-read from their backing store (used for the 401 token-rotation self-heal).
type ReloadableTokenProvider interface {
	TokenProvider
	Reload() (string, error)
}

const defaultTokenCacheTTL = time.Second

// FileTokenSource reads a kap-server token file (e.g. <KIMI_HOME>/server.token).
// It caches the token briefly; Reload forces a re-read.
type FileTokenSource struct {
	path     string
	logger   *slog.Logger
	warnPerm func(msg string)
	cacheTTL time.Duration
	now      func() time.Time

	mu          sync.Mutex
	cachedToken string
	cachedAt    time.Time
	cachedMtime time.Time
	cachedSize  int64
	hasCache    bool
	warnedPerm  bool
}

// FileTokenOption configures a FileTokenSource.
type FileTokenOption func(*FileTokenSource)

// WithTokenLogger sets the logger used for permission warnings.
func WithTokenLogger(logger *slog.Logger) FileTokenOption {
	return func(s *FileTokenSource) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithTokenPermWarn sets a callback invoked once when the token file is
// readable by group/other. The warning message never contains the token value.
func WithTokenPermWarn(fn func(msg string)) FileTokenOption {
	return func(s *FileTokenSource) { s.warnPerm = fn }
}

// WithTokenCacheTTL overrides the short token cache TTL.
func WithTokenCacheTTL(d time.Duration) FileTokenOption {
	return func(s *FileTokenSource) {
		if d >= 0 {
			s.cacheTTL = d
		}
	}
}

// WithTokenClock injects a clock (tests).
func WithTokenClock(now func() time.Time) FileTokenOption {
	return func(s *FileTokenSource) {
		if now != nil {
			s.now = now
		}
	}
}

func NewFileTokenSource(path string, opts ...FileTokenOption) *FileTokenSource {
	s := &FileTokenSource{
		path:     path,
		logger:   slog.Default(),
		cacheTTL: defaultTokenCacheTTL,
		now:      time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Token returns the cached token when fresh, otherwise reads the file.
func (s *FileTokenSource) Token() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hasCache && s.cacheTTL > 0 && s.now().Sub(s.cachedAt) < s.cacheTTL {
		return s.cachedToken, nil
	}
	return s.readLocked(true)
}

// RefreshToken re-reads the file when its metadata changed (bypassing the TTL cache).
func (s *FileTokenSource) RefreshToken() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readLocked(false)
}

// Reload forces a re-read of the token file regardless of cache state.
func (s *FileTokenSource) Reload() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readLocked(true)
}

func (s *FileTokenSource) readLocked(force bool) (string, error) {
	info, err := os.Stat(s.path)
	if err != nil {
		return "", fmt.Errorf("upstream token: stat %s: %w", s.path, err)
	}
	if !force && s.hasCache && info.ModTime().Equal(s.cachedMtime) && info.Size() == s.cachedSize {
		s.cachedAt = s.now()
		return s.cachedToken, nil
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 && !s.warnedPerm {
		s.warnedPerm = true
		msg := fmt.Sprintf("upstream token file %s has overly permissive mode %04o (expected 0600)", s.path, perm)
		if s.warnPerm != nil {
			s.warnPerm(msg)
		} else if s.logger != nil {
			s.logger.Warn(msg)
		}
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		return "", fmt.Errorf("upstream token: read %s: %w", s.path, err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("upstream token: %s is empty", s.path)
	}
	s.cachedToken = token
	s.cachedAt = s.now()
	s.cachedMtime = info.ModTime()
	s.cachedSize = info.Size()
	s.hasCache = true
	return token, nil
}
