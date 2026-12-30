package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/httpapi"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type createAdminOptions struct {
	ConfigPath string
	DataDir    string
	Username   string
	Password   string
}

type createAdminResult struct {
	UserID         string
	Username       string
	AlreadyExisted bool
}

func createAdmin(ctx context.Context, opt createAdminOptions, stdin io.Reader) (*createAdminResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := config.Load(opt.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	dataDir := strings.TrimSpace(expandHome(opt.DataDir))
	if dataDir == "" {
		dataDir = strings.TrimSpace(expandHome(cfg.Server.DataDir))
	}
	if dataDir == "" {
		return nil, errors.New("data dir is required (set server.data_dir or --data-dir)")
	}
	username := strings.TrimSpace(opt.Username)
	if username == "" {
		return nil, errors.New("--username is required")
	}
	if len(username) > auth.MaxUsernameLen {
		return nil, errors.New("username is too long")
	}
	for _, r := range username {
		if r <= 0x20 || r == 0x7f {
			return nil, errors.New("username contains invalid characters")
		}
	}
	password := opt.Password
	if password == "" {
		password = os.Getenv("KIMI_GATEWAY_ADMIN_PASSWORD")
	}
	if password == "" && stdin != nil && !isTerminalReader(stdin) {
		raw, rerr := io.ReadAll(io.LimitReader(stdin, 4096))
		if rerr != nil {
			return nil, fmt.Errorf("read password from stdin: %w", rerr)
		}
		password = strings.TrimSpace(string(raw))
	}
	if password == "" {
		return nil, errors.New("password is required (use --password, KIMI_GATEWAY_ADMIN_PASSWORD or stdin)")
	}
	if len(password) < auth.MinPasswordLen || len(password) > auth.MaxPasswordLen {
		return nil, fmt.Errorf("password must be between %d and %d characters", auth.MinPasswordLen, auth.MaxPasswordLen)
	}

	st, err := store.Open(ctx, store.Config{
		Driver:       cfg.Database.Driver,
		DSN:          cfg.Database.DSN,
		DataDir:      dataDir,
		MaxOpenConns: cfg.Database.MaxOpenConns,
		MaxIdleConns: cfg.Database.MaxIdleConns,
	})
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	defer func() { _ = st.Close() }()
	if err := store.RunMigrations(ctx, st); err != nil {
		return nil, fmt.Errorf("run migrations: %w", err)
	}
	repo := auth.NewSQLRepository(st.Bun())
	existing, err := repo.GetUserByUsername(ctx, username)
	if err != nil {
		return nil, fmt.Errorf("lookup user: %w", err)
	}
	if existing != nil {
		if existing.SystemRole == tenancy.SystemRoleAdmin {
			return &createAdminResult{UserID: existing.UserID, Username: existing.Username, AlreadyExisted: true}, nil
		}
		return nil, fmt.Errorf("username %q already exists with role %s", username, existing.SystemRole)
	}
	hash, err := auth.HashPassword(password, auth.DefaultParams)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	nowMs := time.Now().UnixMilli()
	user := &auth.User{
		UserID:       ulid.Make().String(),
		Username:     username,
		PasswordHash: hash,
		SystemRole:   tenancy.SystemRoleAdmin,
		CreatedAtMs:  nowMs,
		UpdatedAtMs:  nowMs,
	}
	if err := repo.CreateUser(ctx, user); err != nil {
		if errors.Is(err, auth.ErrUsernameTaken) {
			racer, lookupErr := repo.GetUserByUsername(ctx, username)
			if lookupErr == nil && racer != nil && racer.SystemRole == tenancy.SystemRoleAdmin {
				return &createAdminResult{UserID: racer.UserID, Username: racer.Username, AlreadyExisted: true}, nil
			}
		}
		return nil, fmt.Errorf("create admin user: %w", err)
	}
	return &createAdminResult{UserID: user.UserID, Username: user.Username}, nil
}

type pairOptions struct {
	ConfigPath string
	DataDir    string
	URL        string
	TTL        time.Duration
	MaxUses    int
}

type pairResult struct {
	InviteID    string `json:"invite_id"`
	PairURL     string `json:"pair_url"`
	Code        string `json:"code"`
	BaseURL     string `json:"base_url"`
	SystemRole  string `json:"system_role"`
	MaxUses     int    `json:"max_uses"`
	ExpiresAtMs int64  `json:"expires_at_ms"`

	LoopbackOnly bool `json:"-"`
}

func createPairInvite(ctx context.Context, opt pairOptions) (*pairResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := config.Load(opt.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	dataDir := strings.TrimSpace(expandHome(opt.DataDir))
	if dataDir == "" {
		dataDir = strings.TrimSpace(expandHome(cfg.Server.DataDir))
	}
	if dataDir == "" {
		return nil, errors.New("data dir is required (set server.data_dir or --data-dir)")
	}
	st, err := store.Open(ctx, store.Config{
		Driver:       cfg.Database.Driver,
		DSN:          cfg.Database.DSN,
		DataDir:      dataDir,
		MaxOpenConns: cfg.Database.MaxOpenConns,
		MaxIdleConns: cfg.Database.MaxIdleConns,
	})
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	defer func() { _ = st.Close() }()
	if err := store.RunMigrations(ctx, st); err != nil {
		return nil, fmt.Errorf("run migrations: %w", err)
	}
	var adminUID string
	err = st.Bun().NewRaw(`SELECT user_id FROM users WHERE system_role = ? AND disabled = ? ORDER BY created_at_ms ASC LIMIT 1`,
		string(tenancy.SystemRoleAdmin), false).Scan(ctx, &adminUID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && adminUID == "") {
		return nil, errors.New("no admin user found; run create-admin first")
	}
	if err != nil {
		return nil, fmt.Errorf("lookup admin user: %w", err)
	}

	baseURL := strings.TrimSpace(opt.URL)
	loopbackOnly := false
	if baseURL == "" {
		baseURL = defaultGatewayBaseURL(cfg.Server.ListenAddr)
		loopbackOnly = isLoopbackListenAddr(cfg.Server.ListenAddr)
	}
	secret := loadOrRandomSecret(cfg.Auth.SigningSecretFile, dataDir)
	tokens, err := auth.NewTokenService(secret, auth.WithAccessTTL(cfg.Auth.AccessTokenTTL), auth.WithRefreshTTL(cfg.Auth.RefreshTokenTTL))
	if err != nil {
		return nil, fmt.Errorf("new token service: %w", err)
	}
	repo := auth.NewSQLRepository(st.Bun())
	svc := auth.NewService(repo, tokens, auth.WithDataDir(dataDir), auth.WithInviteBaseURL(baseURL))
	ttl := opt.TTL
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	maxUses := opt.MaxUses
	if maxUses <= 0 {
		maxUses = 1
	}
	inv, plainCode, inviteURL, err := svc.CreateInvite(ctx,
		tenancy.Principal{UserID: adminUID, SystemRole: tenancy.SystemRoleAdmin},
		string(tenancy.SystemRoleMember), "", maxUses, ttl)
	if err != nil {
		return nil, fmt.Errorf("create invite: %w", err)
	}
	return &pairResult{
		InviteID:     inv.ID,
		PairURL:      inviteURL,
		Code:         plainCode,
		BaseURL:      baseURL,
		SystemRole:   inv.SystemRole,
		MaxUses:      inv.MaxUses,
		ExpiresAtMs:  inv.ExpiresAtMs,
		LoopbackOnly: loopbackOnly,
	}, nil
}

func defaultGatewayBaseURL(listenAddr string) string {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		addr = "0.0.0.0:18800"
	}
	addrs := httpapi.ResolveAdvertisedAddresses(addr)
	if addrs.PrimaryURL != "" {
		return addrs.PrimaryURL
	}
	return "http://" + addr
}

func isLoopbackListenAddr(listenAddr string) bool {
	addr := strings.TrimSpace(listenAddr)
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isTerminalReader(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

func runCreateAdminCLI(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	t := textFor(resolveCLILang(preScanLangArg(args)))
	fs := flag.NewFlagSet("create-admin", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", os.Getenv("KIMI_GATEWAY_CONFIG"), t.flagConfigDesc)
	dataDir := fs.String("data-dir", "", t.flagDataDirDesc)
	username := fs.String("username", "", t.flagUsernameDesc)
	password := fs.String("password", "", t.flagPasswordDesc)
	langFlag := fs.String("lang", "", t.flagLangDesc)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	t = textFor(resolveCLILang(*langFlag))
	res, err := createAdmin(ctx, createAdminOptions{
		ConfigPath: *cfgPath,
		DataDir:    *dataDir,
		Username:   *username,
		Password:   *password,
	}, stdin)
	if err != nil {
		fmt.Fprintln(stderr, t.createAdminErrPfx, err)
		return 1
	}
	if res.AlreadyExisted {
		fmt.Fprintf(stdout, t.adminExistsFmt, res.UserID, res.Username)
	} else {
		fmt.Fprintf(stdout, t.adminCreatedFmt, res.UserID, res.Username)
	}
	return 0
}

func runPairCLI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	t := textFor(resolveCLILang(preScanLangArg(args)))
	fs := flag.NewFlagSet("pair", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", os.Getenv("KIMI_GATEWAY_CONFIG"), t.flagConfigDesc)
	dataDir := fs.String("data-dir", "", t.flagDataDirDesc)
	gatewayURL := fs.String("url", "", t.flagURLDesc)
	ttl := fs.Duration("ttl", 15*time.Minute, t.flagTTLDesc)
	maxUses := fs.Int("max-uses", 1, t.flagMaxUsesDesc)
	jsonOut := fs.Bool("json", false, t.flagJSONDesc)
	langFlag := fs.String("lang", "", t.flagLangDesc)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	t = textFor(resolveCLILang(*langFlag))
	res, err := createPairInvite(ctx, pairOptions{
		ConfigPath: *cfgPath,
		DataDir:    *dataDir,
		URL:        *gatewayURL,
		TTL:        *ttl,
		MaxUses:    *maxUses,
	})
	if err != nil {
		fmt.Fprintln(stderr, t.pairErrPrefix, err)
		return 1
	}
	if !*jsonOut {
		writePairCard(stdout, res, *ttl, resolveCLILang(*langFlag))
		return 0
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(res); err != nil {
		fmt.Fprintln(stderr, "pair error:", err)
		return 1
	}
	return 0
}

func loadOrRandomSecret(secretFile, dataDir string) []byte {
	path := strings.TrimSpace(expandHome(secretFile))
	if path == "" {
		path = filepath.Join(dataDir, "jwt_signing_secret")
	}
	if raw, err := os.ReadFile(path); err == nil {
		s := []byte(strings.TrimSpace(string(raw)))
		if len(s) >= auth.MinSigningSecretLen {
			return s
		}
	}
	buf := make([]byte, 32)
	_, _ = rand.Read(buf)
	return []byte(hex.EncodeToString(buf))
}

func expandHome(p string) string {
	p = strings.TrimSpace(p)
	if p == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
		return p
	}
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}
