package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/simiooo/kimimi-gateway/protocol"
)

// DefaultBanCooldown is the 42901 auth-ban cooldown (upstream bans for 60s; we
// wait 65s to be sure we cross the ban window).
const DefaultBanCooldown = 65 * time.Second

// UpstreamResponse is a parsed kap-server REST envelope plus HTTP metadata.
// Even for non-2xx responses the envelope code is parsed when present.
type UpstreamResponse struct {
	HTTPStatus int
	Code       int
	Msg        string
	RequestID  string
	Data       json.RawMessage
	Header     http.Header
	RawBody    []byte
}

// RequestOptions adjusts per-request behavior.
type RequestOptions struct {
	// RetrySafe allows the 401 token-reload self-heal to replay the request
	// once after the token changed. GET/HEAD are always retry-safe.
	RetrySafe bool
}

// BanGuard tracks the upstream 42901 IP ban cooldown. While active, callers
// must not send any upstream request.
type BanGuard struct {
	cooldown time.Duration
	now      func() time.Time

	mu          sync.Mutex
	bannedUntil time.Time
}

func NewBanGuard(cooldown time.Duration) *BanGuard {
	return NewBanGuardWithClock(cooldown, time.Now)
}

func NewBanGuardWithClock(cooldown time.Duration, now func() time.Time) *BanGuard {
	if cooldown <= 0 {
		cooldown = DefaultBanCooldown
	}
	if now == nil {
		now = time.Now
	}
	return &BanGuard{cooldown: cooldown, now: now}
}

// Check returns a *BannedError when the cooldown is still active.
func (g *BanGuard) Check() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if now.Before(g.bannedUntil) {
		remaining := g.bannedUntil.Sub(now)
		ms := remaining.Milliseconds()
		if ms <= 0 {
			ms = 1
		}
		return &BannedError{RetryAfter: remaining, RetryAfterMs: ms}
	}
	return nil
}

// RecordBan starts the cooldown window from now.
func (g *BanGuard) RecordBan() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bannedUntil = g.now().Add(g.cooldown)
}

// Banned reports whether the cooldown is active and the remaining duration.
func (g *BanGuard) Banned() (bool, time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if now.Before(g.bannedUntil) {
		return true, g.bannedUntil.Sub(now)
	}
	return false, 0
}

// BannedUntil returns the end of the current cooldown window.
func (g *BanGuard) BannedUntil() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.bannedUntil
}

// Reset clears the cooldown (tests / admin recovery).
func (g *BanGuard) Reset() {
	g.mu.Lock()
	g.bannedUntil = time.Time{}
	g.mu.Unlock()
}

type clientOptions struct {
	httpClient *http.Client
	banGuard   *BanGuard
	cooldown   time.Duration
	logger     *slog.Logger
	clock      func() time.Time
}

// Option configures NewClient.
type Option func(*clientOptions)

func WithHTTPClient(hc *http.Client) Option {
	return func(o *clientOptions) {
		if hc != nil {
			o.httpClient = hc
		}
	}
}

func WithBanGuard(bg *BanGuard) Option {
	return func(o *clientOptions) {
		if bg != nil {
			o.banGuard = bg
		}
	}
}

func WithBanCooldown(d time.Duration) Option {
	return func(o *clientOptions) {
		if d > 0 {
			o.cooldown = d
		}
	}
}

func WithClientLogger(l *slog.Logger) Option {
	return func(o *clientOptions) {
		if l != nil {
			o.logger = l
		}
	}
}

func WithClientClock(now func() time.Time) Option {
	return func(o *clientOptions) {
		if now != nil {
			o.clock = now
		}
	}
}

// Client is the upstream kap-server HTTP client.
type Client struct {
	baseURL    string
	tokens     TokenProvider
	httpClient *http.Client
	transport  *http.Transport
	banGuard   *BanGuard
	logger     *slog.Logger
}

func NewClient(baseURL string, tokens TokenProvider, opts ...Option) (*Client, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, errors.New("upstream: baseURL is required")
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("upstream: invalid baseURL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("upstream: invalid baseURL scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("upstream: baseURL host is required")
	}
	if tokens == nil {
		return nil, errors.New("upstream: token provider is required")
	}

	o := &clientOptions{
		cooldown: DefaultBanCooldown,
		logger:   slog.Default(),
		clock:    time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}

	var transport *http.Transport
	if o.httpClient == nil {
		transport = &http.Transport{
			Proxy:                 nil,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   64,
			MaxConnsPerHost:       128,
			IdleConnTimeout:       90 * time.Second,
			ExpectContinueTimeout: time.Second,
		}
		o.httpClient = &http.Client{Transport: transport}
	}

	banGuard := o.banGuard
	if banGuard == nil {
		banGuard = NewBanGuardWithClock(o.cooldown, o.clock)
	}

	return &Client{
		baseURL:    baseURL,
		tokens:     tokens,
		httpClient: o.httpClient,
		transport:  transport,
		banGuard:   banGuard,
		logger:     o.logger,
	}, nil
}

// Close releases idle HTTP connections held by the client.
func (c *Client) Close() {
	if c.transport != nil {
		c.transport.CloseIdleConnections()
		return
	}
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

// BanGuard returns the shared 42901 cooldown guard.
func (c *Client) BanGuard() *BanGuard { return c.banGuard }

// resolveURL joins baseURL and path. Rules (locked by tests):
//   - baseURL's trailing "/" is trimmed.
//   - path may be "/api/v1/..." or a resource path like "/sessions/...".
//   - if baseURL already ends with "/api/v1", a path "/api/v1/..." is joined
//     without duplicating the prefix.
//   - if neither has "/api/v1", "/api/v1" is prepended to the path.
func resolveURL(baseURL, path string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	p := path
	if p == "" {
		p = "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	baseHasAPIV1 := strings.HasSuffix(base, "/api/v1")
	pathHasAPIV1 := p == "/api/v1" || strings.HasPrefix(p, "/api/v1/") || strings.HasPrefix(p, "/api/v1?")
	switch {
	case baseHasAPIV1 && pathHasAPIV1:
		p = strings.TrimPrefix(p, "/api/v1")
		if p == "" {
			p = "/"
		}
	case !baseHasAPIV1 && !pathHasAPIV1:
		p = "/api/v1" + p
	}
	return base + p
}

// Do sends an HTTP request to upstream and parses the response envelope.
// body is sent verbatim via bytes.NewReader when non-nil (never re-marshalled).
// The request context derives from ctx, so caller cancellation propagates.
func (c *Client) Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*UpstreamResponse, error) {
	return c.DoWithOptions(ctx, method, path, body, extraHeaders, RequestOptions{})
}

func (c *Client) DoWithOptions(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string, opts RequestOptions) (*UpstreamResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if method == "" {
		method = http.MethodGet
	}
	canRefresh := opts.RetrySafe || method == http.MethodGet || method == http.MethodHead

	token, err := c.tokens.Token()
	if err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := c.banGuard.Check(); err != nil {
			return nil, err
		}
		resp, err := c.doOnce(ctx, method, path, body, extraHeaders, token)
		if err != nil {
			return nil, err
		}
		if resp.HTTPStatus == http.StatusTooManyRequests && resp.Code == protocol.CodeAuthRateLimited {
			c.banGuard.RecordBan()
			if c.logger != nil {
				c.logger.Warn("upstream auth failure ban detected; cooling down", "http_status", resp.HTTPStatus, "code", resp.Code)
			}
			return resp, nil
		}
		if attempt == 0 && canRefresh && resp.HTTPStatus == http.StatusUnauthorized && resp.Code != protocol.CodeAuthRateLimited {
			if reloader, ok := c.tokens.(ReloadableTokenProvider); ok {
				newToken, reloadErr := reloader.Reload()
				if reloadErr == nil && newToken != "" && newToken != token {
					token = newToken
					continue
				}
			}
		}
		return resp, nil
	}
	return nil, errors.New("upstream: unreachable retry state")
}

func (c *Client) doOnce(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string, token string) (*UpstreamResponse, error) {
	fullURL := resolveURL(c.baseURL, path)
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, reader)
	if err != nil {
		return nil, fmt.Errorf("upstream: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("upstream: read response: %w", err)
	}
	out := &UpstreamResponse{
		HTTPStatus: resp.StatusCode,
		Header:     resp.Header.Clone(),
		RawBody:    raw,
	}
	if len(raw) > 0 {
		var env struct {
			Code      int             `json:"code"`
			Msg       string          `json:"msg"`
			Data      json.RawMessage `json:"data"`
			RequestID string          `json:"request_id"`
		}
		if err := json.Unmarshal(raw, &env); err == nil {
			out.Code = env.Code
			out.Msg = env.Msg
			out.RequestID = env.RequestID
			out.Data = env.Data
		}
	}
	return out, nil
}
