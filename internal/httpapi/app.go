package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/gofrs/flock"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/riverqueue/river"
	"github.com/uptrace/bun"

	"crypto/subtle"
	"github.com/simiooo/kimimi-gateway/internal/adminapi"
	"github.com/simiooo/kimimi-gateway/internal/attachments"
	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
	"github.com/simiooo/kimimi-gateway/internal/gatewayws"
	"github.com/simiooo/kimimi-gateway/internal/instancename"
	"github.com/simiooo/kimimi-gateway/internal/interactions"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/permadmin"
	"github.com/simiooo/kimimi-gateway/internal/preview"
	"github.com/simiooo/kimimi-gateway/internal/projects"
	"github.com/simiooo/kimimi-gateway/internal/prompting"
	"github.com/simiooo/kimimi-gateway/internal/selfupdate"
	"github.com/simiooo/kimimi-gateway/internal/sessions"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/supervisor"
	gwsync "github.com/simiooo/kimimi-gateway/internal/sync"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/internal/version"
	"github.com/simiooo/kimimi-gateway/protocol"
)

const (
	gatewayEndpointFilename = "gateway_endpoint"
	instanceIDFilename      = "instance.id"
)

var versionString = version.Version

// options collects injectable collaborator overrides for NewApp (primarily used
// by tests).
type options struct {
	tokenProvider    upstream.TokenProvider
	hookRelayCommand string
	logger           *slog.Logger
	onListening      func(StartupSummary)
}

// StartupSummary is delivered once after the HTTP listener is bound and the
// service is ready to accept traffic. It feeds the CLI startup card.
type StartupSummary struct {
	BindAddr          string
	LoopbackURL       string
	LANURLs           []string
	PrimaryURL        string
	AllInterfaceURLs  []InterfaceURLInfo
	LoopbackOnly      bool
	NeedsBootstrap    bool
	BootstrapCode     string
	BootstrapFilePath string
	Version           string
}

// Option configures NewApp.
type Option func(*options)

// WithTokenProvider overrides the upstream bearer token source (instead of
// reading <upstream.home_dir>/server.token).
func WithTokenProvider(tp upstream.TokenProvider) Option {
	return func(o *options) {
		if tp != nil {
			o.tokenProvider = tp
		}
	}
}

// WithHookRelayCommand overrides the command string written into the managed
// hooks block when auto_recovery.manage_hooks is enabled.
func WithHookRelayCommand(cmd string) Option {
	return func(o *options) {
		o.hookRelayCommand = strings.TrimSpace(cmd)
	}
}

// WithLogger overrides the application logger.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithOnListening registers a callback invoked once after the listener has
// bound, gateway_endpoint has been written and the server is serving. The
// default is nil (no output).
func WithOnListening(fn func(StartupSummary)) Option {
	return func(o *options) {
		if fn != nil {
			o.onListening = fn
		}
	}
}

// App owns every assembled gateway subsystem and its lifecycle.
type App struct {
	cfg       config.Config
	dataDir   string
	logger    *slog.Logger
	startedAt time.Time

	flock      *flock.Flock
	st         *store.Store
	db         *bun.DB
	secret     []byte
	tokens     *auth.TokenService
	authSvc    *auth.Service
	instanceID string

	aclStore   *store.SQLACLStore
	resolver   *tenancy.Resolver
	pathPolicy *tenancy.PathPolicy

	upTokenPath string
	upTokenFile *upstream.FileTokenSource
	upTokenProv upstream.TokenProvider
	upClient    *upstream.Client
	pool        *upstream.Pool
	sup         *supervisor.Supervisor

	rivers          *river.Workers
	riverClient     *river.Client[*sql.Tx]
	attSvc          *attachments.Service
	roomMgr         *collab.RoomManager
	deliveryOrch    *delivery.Orchestrator
	compensator     *prompting.CRDTDraftCompensator
	lockMgr         *locks.Manager
	notes           *autorecover.NoteService
	healer          *autorecover.Healer
	hookHandler     *autorecover.HookHandler
	hookServer      *http.Server
	hookLn          net.Listener
	projectsSvc     *projects.Service
	sessionsSvc     *sessions.Service
	interactionsSvc *interactions.Service
	promptingSvc    *prompting.Service
	previewSvc      *preview.Service
	syncEngine      *gwsync.Engine
	hub             *gatewayws.Hub
	hubPtr          atomic.Pointer[gatewayws.Hub]
	adminSvc        *adminapi.Service
	selfUpdateCtrl  *selfupdate.Controller
	serveMu         sync.Mutex
	serveCancel     context.CancelFunc

	handler http.Handler

	onListening func(StartupSummary)

	baseURL    atomic.Value
	ready      atomic.Bool
	migrations bool

	urlMu       sync.RWMutex
	loopbackURL string
	primaryURL  string
	lanURLs     []string

	startMu   sync.Mutex
	startDone bool
	startErr  error

	runMu     sync.Mutex
	runCtx    context.Context
	runCancel context.CancelFunc
	wg        sync.WaitGroup

	httpMu     sync.Mutex
	httpServer *http.Server
	httpLn     net.Listener

	previewRootsMu    sync.Mutex
	previewRootsCache map[string]previewRootsCacheEntry

	closeOnce sync.Once
}

// NewApp performs all synchronous startup work: single-instance flock, DB open
// and migrations, auth bootstrap, service construction, route assembly and the
// loopback hook endpoint. Network loops (upstream pool, River workers, sweepers)
// start in Start.
func NewApp(ctx context.Context, cfg config.Config, opts ...Option) (*App, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	o := &options{logger: slog.Default()}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	dataDir := expandHome(cfg.Server.DataDir)
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("httpapi: server.data_dir must not be empty")
	}
	if strings.TrimSpace(cfg.Upstream.BaseURL) == "" {
		cfg.Upstream.BaseURL = config.Default().Upstream.BaseURL
	}
	if cfg.Media.MaxUploadMB <= 0 {
		cfg.Media.MaxUploadMB = config.Default().Media.MaxUploadMB
	}
	if cfg.Tenancy.UnclaimedPolicy == "" {
		cfg.Tenancy.UnclaimedPolicy = "admin_only"
	}

	app := &App{
		cfg:         cfg,
		dataDir:     dataDir,
		logger:      o.logger,
		startedAt:   time.Now().UTC(),
		onListening: o.onListening,
	}
	fail := func(err error) (*App, error) {
		_ = app.Close()
		return nil, err
	}

	flockHandle, err := store.AcquireDataDirLock(dataDir)
	if err != nil {
		return nil, fmt.Errorf("acquire data dir lock: %w", err)
	}
	app.flock = flockHandle

	st, err := store.Open(ctx, store.Config{
		Driver:       cfg.Database.Driver,
		DSN:          cfg.Database.DSN,
		DataDir:      dataDir,
		MaxOpenConns: cfg.Database.MaxOpenConns,
		MaxIdleConns: cfg.Database.MaxIdleConns,
	})
	if err != nil {
		return fail(fmt.Errorf("open store: %w", err))
	}
	app.st = st
	app.db = st.Bun()
	if err := store.RunMigrations(ctx, st); err != nil {
		return fail(fmt.Errorf("run migrations: %w", err))
	}
	app.migrations = true

	secretPath := expandHome(cfg.Auth.SigningSecretFile)
	if strings.TrimSpace(secretPath) == "" {
		secretPath = filepath.Join(dataDir, "jwt_signing_secret")
	}
	secret, err := loadOrCreateSecret(secretPath, 32)
	if err != nil {
		return fail(fmt.Errorf("load jwt signing secret: %w", err))
	}
	app.secret = secret
	tokens, err := auth.NewTokenService(secret, auth.WithAccessTTL(cfg.Auth.AccessTokenTTL), auth.WithRefreshTTL(cfg.Auth.RefreshTokenTTL))
	if err != nil {
		return fail(fmt.Errorf("new token service: %w", err))
	}
	app.tokens = tokens
	authSvc := auth.NewService(auth.NewSQLRepository(st.Bun()), tokens, auth.WithDataDir(dataDir))
	app.authSvc = authSvc
	if _, err := authSvc.EnsureBootstrap(ctx, dataDir); err != nil {
		return fail(fmt.Errorf("ensure bootstrap token: %w", err))
	}
	instanceID, err := loadOrCreateInstanceID(dataDir)
	if err != nil {
		return fail(fmt.Errorf("load gateway_instance_id: %w", err))
	}
	app.instanceID = instanceID

	aclStore := store.NewSQLACLStore(st.Bun())
	app.aclStore = aclStore
	resolver, err := tenancy.NewResolver(aclStore, tenancy.PolicyConfig{UnclaimedPolicy: cfg.Tenancy.UnclaimedPolicy})
	if err != nil {
		return fail(fmt.Errorf("new tenancy resolver: %w", err))
	}
	app.resolver = resolver
	resolver.Groups = aclStore
	resolver.UserPolicies = aclStore
	if savedPolicy, perr := aclStore.GetInstancePolicy(context.Background()); perr == nil && strings.TrimSpace(savedPolicy) != "" {
		if serr := resolver.SetUnclaimedPolicy(savedPolicy); serr != nil {
			app.logger.Warn("stored unclaimed policy invalid, keeping config default")
		}
	}
	pathPolicy, err := tenancy.NewPathPolicy(cfg.Projects.AllowedParentRoots)
	if err != nil {
		return fail(fmt.Errorf("new path policy: %w", err))
	}
	app.pathPolicy = pathPolicy

	app.upTokenPath = resolveUpstreamTokenPath(cfg)
	var tokenProv upstream.TokenProvider
	if o.tokenProvider != nil {
		tokenProv = o.tokenProvider
	} else {
		src := upstream.NewFileTokenSource(app.upTokenPath, upstream.WithTokenLogger(o.logger))
		app.upTokenFile = src
		tokenProv = src
	}
	app.upTokenProv = tokenProv

	upClient, err := upstream.NewClient(cfg.Upstream.BaseURL, tokenProv, upstream.WithClientLogger(o.logger))
	if err != nil {
		return fail(fmt.Errorf("new upstream client: %w", err))
	}
	app.upClient = upClient

	pool, err := upstream.NewPool(upstream.Config{
		BaseURL:       cfg.Upstream.BaseURL,
		TokenProvider: tokenProv,
		Shards:        cfg.Upstream.WSShards,
		Logger:        o.logger,
	})
	if err != nil {
		return fail(fmt.Errorf("new upstream pool: %w", err))
	}
	app.pool = pool

	supCfg, err := buildSupervisorConfig(cfg, app.upTokenPath, o.logger)
	if err != nil {
		return fail(fmt.Errorf("configure supervisor: %w", err))
	}
	supCfg.BusyChecker = app.countBusyUpstreamSessions
	sup, err := supervisor.New(supCfg)
	if err != nil {
		return fail(fmt.Errorf("new supervisor: %w", err))
	}
	app.sup = sup

	workers := river.NewWorkers()
	deliveryWorker := &jobs.PromptDeliveryWorker{DB: st.Bun()}
	river.AddWorker(workers, deliveryWorker)
	riverClient, err := jobs.NewRiverClient(st.Driver(), st.SQLDB(), jobs.DefaultRiverConfig(workers))
	if err != nil {
		return fail(fmt.Errorf("new river client: %w", err))
	}
	app.rivers = workers
	app.riverClient = riverClient
	deliveryWorker.RiverClient = riverClient

	attSvc, err := attachments.NewService(st, attachments.Config{
		DataDir:         dataDir,
		MaxUploadBytes:  cfg.Media.MaxUploadMB << 20,
		RiverClient:     riverClient,
		UpstreamBaseURL: cfg.Upstream.BaseURL,
		Tokens:          tokenProv,
		Logger:          o.logger,
		SessionAccessChecker: func(ctx context.Context, p tenancy.Principal, sessionID string) bool {
			dec, rerr := resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
			return rerr == nil && dec.CanRead
		},
	})
	if err != nil {
		return fail(fmt.Errorf("new attachments service: %w", err))
	}
	app.attSvc = attSvc
	attachments.RegisterWorkers(workers, attSvc)

	roomMgr, err := collab.NewRoomManager(st, riverClient, collab.Config{Logger: o.logger})
	if err != nil {
		return fail(fmt.Errorf("new room manager: %w", err))
	}
	app.roomMgr = roomMgr

	compensator := prompting.NewCRDTDraftCompensator(roomMgr)
	compensator.OnNotice = app.handleDraftCompensationNotice
	app.compensator = compensator

	deliveryOrch := delivery.NewOrchestrator(
		st.Bun(),
		delivery.NewUpstreamAdapter(upClient),
		delivery.Config{RequestTimeout: cfg.Upstream.RequestTimeout, Logger: o.logger},
		delivery.WithAttachmentRefresher(attSvc),
		delivery.WithAttachmentReuploader(attSvc),
		delivery.WithDraftCompensator(compensator),
		delivery.WithEventPublisher(&deliveryEventPublisher{app: app}),
	)
	app.deliveryOrch = deliveryOrch
	deliveryWorker.Deliverer = deliveryOrch

	lockMgr := locks.NewManager()
	lockMgr.OnInteractionDecided(app.publishInteractionDecided)
	app.lockMgr = lockMgr

	notes := autorecover.NewNoteService(st.Bun())
	app.notes = notes
	bridge := &upstreamAutoRecoverBridge{client: upClient}
	healer, err := autorecover.NewHealer(st.Bun(), bridge, autorecover.Config{
		DisableGlobally: !cfg.AutoRecovery.AutoRecoveryEnabled(),
		Notes:           notes,
		OnRecoveryEvent: app.publishRecoveryEvent,
		GatewayVersion:  version.Version,
	})
	if err != nil {
		return fail(fmt.Errorf("new autorecover healer: %w", err))
	}
	app.healer = healer

	projectsSvc, err := projects.NewService(projects.Config{
		DB:              st.Bun(),
		ACL:             aclStore,
		ACLResolver:     resolver,
		PathPolicy:      pathPolicy,
		Upstream:        &projects.ClientGateway{Client: upClient},
		OnAccessRevoked: app.revokeProjectAccess,
		Logger:          o.logger,
	})
	if err != nil {
		return fail(fmt.Errorf("new projects service: %w", err))
	}
	app.projectsSvc = projectsSvc

	httpClient := &http.Client{
		Transport: &http.Transport{
			Proxy:               nil,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     90 * time.Second,
		},
		Timeout: 5 * time.Minute,
	}
	sessionsSvc, err := sessions.NewService(sessions.Config{
		Upstream: upClient,
		Resolver: resolver,
		DB:       st.Bun(),
		ACLStore: aclStore,
		Locks:    lockMgr,
		Logger:   o.logger,
		Hooks: sessions.Hooks{
			OnAccessChanged: func(sessionID string) {
				if h := app.hubPtr.Load(); h != nil {
					h.RevokeSessionAccess(sessionID, "", "access_changed")
				}
				if app.syncEngine != nil {
					app.syncEngine.RevokeAccess("", "", sessionID)
				}
			},
			OnSessionRemoved: func(sessionID string) {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				if app.syncEngine != nil {
					_ = app.syncEngine.RemoveSessionSummary(cleanupCtx, sessionID)
					app.syncEngine.RevokeAccess("", "", sessionID)
				}
			},
			OnSideChatAdded: func(sessionID, agentID, title, createdBy string) {
				h := app.hubPtr.Load()
				if h == nil {
					return
				}
				raw, merr := json.Marshal(protocol.SideChatAddedEvent{
					SessionID:   sessionID,
					AgentID:     agentID,
					CreatedBy:   createdBy,
					Title:       title,
					CreatedAtMs: time.Now().UnixMilli(),
				})
				if merr != nil {
					return
				}
				h.BroadcastSession(sessionID, protocol.Envelope{
					Type:    string(protocol.MsgSideChatAdded),
					Channel: protocol.ChannelSync,
					Payload: raw,
				})
			},
		},
		SeedDraft: func(seedCtx context.Context, sessionID, userID, text string) error {
			roomKey := fmt.Sprintf("personal:%s:s:%s:a:main", userID, sessionID)
			return roomMgr.RestoreDraftContent(seedCtx, roomKey, collab.DraftRestore{Text: text})
		},
		RawExport: &sessions.RawUpstream{
			BaseURL:    cfg.Upstream.BaseURL,
			HTTPClient: httpClient,
			TokenSource: func(context.Context) (string, error) {
				return tokenProv.Token()
			},
		},
	})
	if err != nil {
		return fail(fmt.Errorf("new sessions service: %w", err))
	}
	app.sessionsSvc = sessionsSvc
	if _, err := sessionsSvc.ResumePendingForks(ctx); err != nil && o.logger != nil {
		o.logger.Warn("resume pending forks failed", "error", err)
	}

	interactionsSvc, err := interactions.NewService(interactions.Config{
		Locks: lockMgr,
		Doer: func(callCtx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*interactions.HTTPUpstreamResult, error) {
			resp, derr := upClient.Do(callCtx, method, path, body, extraHeaders)
			if resp == nil {
				return nil, derr
			}
			return &interactions.HTTPUpstreamResult{
				HTTPStatus: resp.HTTPStatus,
				Code:       resp.Code,
				Msg:        resp.Msg,
				Data:       resp.Data,
			}, derr
		},
		Resolver: resolver,
		UserNameFunc: func(callCtx context.Context, userID string) string {
			user, uerr := authSvc.GetUser(callCtx, userID)
			if uerr != nil || user == nil {
				return ""
			}
			return user.Username
		},
	})
	if err != nil {
		return fail(fmt.Errorf("new interactions service: %w", err))
	}
	app.interactionsSvc = interactionsSvc

	promptingSvc, err := prompting.NewService(prompting.Config{
		DB:                 st.Bun(),
		River:              riverClient,
		Rooms:              roomMgr,
		Locks:              lockMgr,
		Doer:               prompting.DoerFunc(upClient.Do),
		Resolver:           resolver,
		Canceler:           deliveryOrch,
		Compensator:        compensator,
		CanSendExtra:       sessionsSvc.CanSendPrompt,
		AttachmentResolver: attSvc,
		OnUserPrompt:       healer.ClearUserHaltedOnManualPrompt,
		OnUserHalted:       healer.MarkUserHalted,
		OnDeliveryNotice:   app.handleDeliveryNotice,
	})
	if err != nil {
		return fail(fmt.Errorf("new prompting service: %w", err))
	}
	app.promptingSvc = promptingSvc

	previewSecret := sha256.Sum256(append([]byte("kimimi-gateway-preview-v1:"), secret...))
	previewSvc, err := preview.NewService(preview.Config{
		SecretKey:            previewSecret[:],
		AllowedParentRoots:   cfg.Projects.AllowedParentRoots,
		ProjectRootsResolver: app.userPreviewRoots,
		Logger:               o.logger,
	})
	if err != nil {
		return fail(fmt.Errorf("new preview service: %w", err))
	}
	app.previewSvc = previewSvc

	syncEngine, err := gwsync.NewEngine(gwsync.Config{
		Store:                st,
		ACLResolver:          resolver,
		Upstream:             pool,
		UpstreamDoer:         upClient,
		ListSnapshotProvider: app.listSnapshotProvider,
		Deliver:              app.deliverSyncFrame,
		Logger:               o.logger,
	})
	if err != nil {
		return fail(fmt.Errorf("new sync engine: %w", err))
	}
	app.syncEngine = syncEngine

	hub := gatewayws.NewHub(gatewayws.Config{
		Tokens:              tokens,
		Resolver:            resolver,
		Rooms:               roomMgr,
		Sync:                gatewayws.NewSyncBridgeAdapter(syncEngine),
		TaskForward:         gatewayws.TaskForwardFromPool(pool),
		PromptCommit:        promptingSvc.CommitPrompt,
		CancelDelivery:      promptingSvc.CancelDelivery,
		SubscribeUpstream:   pool.SubscribeDownstream,
		UnsubscribeUpstream: pool.UnsubscribeDownstream,
		DisplayNameFor:      app.displayNameFor,
		DiagMetrics:         app.diagMetrics,
		EventsLister:        app.eventsLister,
		LogsTail:            app.logsTail,
		Logger:              o.logger,
	})
	app.hub = hub
	app.hubPtr.Store(hub)

	pool.OnShardEvent(func(shard int, frame []byte) {
		hub.HandleUpstreamShardFrame(shard, frame)
	})
	pool.OnGlobalEvent(func(frame []byte) {
		hub.HandleUpstreamGlobalFrame(frame)
	})
	pool.OnSessionEpoch(func(sessionID string, shard int, reason string) {
		syncEngine.NotifySessionEpoch(sessionID, reason)
	})

	adminSvc := adminapi.NewService(adminapi.Config{
		DB:             st.Bun(),
		River:          riverClient,
		Supervisor:     sup,
		Connections:    hubConnections{app: app},
		Resolver:       resolver,
		GatewayVersion: version.Version,
		InstanceID:     instanceID,
		StartedAt:      app.startedAt,
		DataDir:        dataDir,
		Resubscribe:    app.resubscribeSession,
		RevokeUserSessions: func(revokeCtx context.Context, userID string) error {
			return authSvc.RevokeAllSessions(revokeCtx, userID)
		},
		UpstreamInfo: func() map[string]any {
			return map[string]any{
				"ws_connected":   true,
				"server_version": version.Version,
				"rtt_ms":         0,
			}
		},
	})
	app.adminSvc = adminSvc
	app.selfUpdateCtrl = selfupdate.NewController(filepath.Join(dataDir, "selfupdate"), version.Version, nil)

	hookSecret, err := autorecover.LoadOrCreateHookSecret(dataDir)
	if err != nil {
		return fail(fmt.Errorf("prepare hook secret: %w", err))
	}
	hookHandler := autorecover.NewInternalHookHandler(autorecover.InternalHookConfig{
		DataDir:              dataDir,
		Notes:                notes,
		Healer:               healer,
		Secret:               hookSecret,
		DisableOnStopFailure: !cfg.AutoRecovery.StopFailureAutoRecoveryEnabled(),
	})
	app.hookHandler = hookHandler
	hookLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fail(fmt.Errorf("listen loopback hook endpoint: %w", err))
	}
	app.hookLn = hookLn
	hookURL := "http://" + hookLn.Addr().String()
	if err := autorecover.WriteInternalEndpointFile(dataDir, hookURL); err != nil {
		return fail(fmt.Errorf("write internal endpoint file: %w", err))
	}
	app.hookServer = &http.Server{Handler: hookHandler, ReadHeaderTimeout: 10 * time.Second}

	if cfg.AutoRecovery.ManageHooks {
		configPath := resolveAutoRecoveryConfigPath(cfg)
		hookCmd := o.hookRelayCommand
		if hookCmd == "" {
			exe, exeErr := os.Executable()
			if exeErr != nil {
				return fail(fmt.Errorf("resolve executable for managed hooks: %w", exeErr))
			}
			if abs, absErr := filepath.Abs(exe); absErr == nil {
				exe = abs
			}
			hookCmd = fmt.Sprintf("%s hook-relay --data-dir %s", shellQuote(exe), shellQuote(dataDir))
		}
		changed, installErr := autorecover.InstallManagedHooks(configPath, hookCmd)
		if installErr != nil {
			return fail(fmt.Errorf("install managed hooks into %s: %w", configPath, installErr))
		}
		o.logger.Info("managed upstream hooks installed", "config_path", configPath, "changed", changed)
	}

	handler, err := app.buildHandler()
	if err != nil {
		return fail(err)
	}
	app.handler = app.draftBoundNotifyMiddleware(handler)
	return app, nil
}

// Handler returns the fully assembled root HTTP handler.
func (a *App) Handler() http.Handler { return a.handler }

// Config returns a copy of the effective configuration.
func (a *App) Config() config.Config { return a.cfg }

// DataDir returns the resolved data directory.
func (a *App) DataDir() string { return a.dataDir }

// InstanceID returns the stable gateway instance id.
func (a *App) InstanceID() string { return a.instanceID }

// BaseURL returns the HTTP base URL for same-host requests once ListenAndServe
// has bound a listener (loopback when bound to a wildcard address).
func (a *App) BaseURL() string {
	if v := a.baseURL.Load(); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// LoopbackURL returns the loopback URL after binding (empty when bound
// exclusively to a non-loopback IP).
func (a *App) LoopbackURL() string {
	a.urlMu.RLock()
	defer a.urlMu.RUnlock()
	return a.loopbackURL
}

// PrimaryAdvertisedURL returns the URL advertised to phones: the first LAN URL
// when bound to a wildcard address with LAN interfaces, otherwise the bound
// loopback/IP URL.
func (a *App) PrimaryAdvertisedURL() string {
	a.urlMu.RLock()
	defer a.urlMu.RUnlock()
	if a.primaryURL != "" {
		return a.primaryURL
	}
	return a.BaseURL()
}

// AdvertisedURLs returns every reachable URL (LAN URLs for wildcard binds,
// otherwise the single bound URL).
func (a *App) AdvertisedURLs() []string {
	a.urlMu.RLock()
	defer a.urlMu.RUnlock()
	if len(a.lanURLs) > 0 {
		return append([]string(nil), a.lanURLs...)
	}
	if a.primaryURL != "" {
		return []string{a.primaryURL}
	}
	return nil
}

func (a *App) setAdvertised(addrs AdvertisedAddresses) {
	a.urlMu.Lock()
	a.loopbackURL = addrs.LoopbackURL
	a.primaryURL = addrs.PrimaryURL
	a.lanURLs = append([]string(nil), addrs.LANURLs...)
	a.urlMu.Unlock()
}

// Ready reports whether Start completed and the background subsystems run.
func (a *App) Ready() bool { return a.ready.Load() }

func (a *App) setBaseURL(u string) { a.baseURL.Store(u) }

// Start launches all background subsystems. It is idempotent.
func (a *App) Start(ctx context.Context) error {
	a.startMu.Lock()
	defer a.startMu.Unlock()
	if a.startDone {
		return a.startErr
	}
	a.startDone = true
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	a.runMu.Lock()
	a.runCtx = runCtx
	a.runCancel = cancel
	a.runMu.Unlock()

	startWithFailure := func(err error) error {
		a.startErr = err
		cancel()
		return err
	}

	if err := a.pool.Start(runCtx); err != nil {
		return startWithFailure(fmt.Errorf("start upstream pool: %w", err))
	}
	if a.sup != nil {
		supErr := a.sup.Start(runCtx)
		if supErr != nil {
			mode := strings.ToLower(strings.TrimSpace(a.cfg.Supervisor.Mode))
			if mode == "managed" || mode == "adopt" {
				return startWithFailure(fmt.Errorf("start supervisor: %w", supErr))
			}
			a.logger.Warn("supervisor external monitor start failed", "error", supErr)
		}
	}
	if err := a.riverClient.Start(runCtx); err != nil {
		return startWithFailure(fmt.Errorf("start river client: %w", err))
	}
	if err := jobs.RecoverAllLanes(runCtx, a.db, a.riverClient); err != nil {
		a.logger.Warn("recover delivery lanes failed", "error", err)
	}
	if err := a.syncEngine.Start(runCtx); err != nil {
		return startWithFailure(fmt.Errorf("start sync engine: %w", err))
	}
	a.roomMgr.RunMaintenance(runCtx)

	// The loopback hook server goroutine is owned by hookServer.Shutdown at
	// teardown step 6 rather than the internal-loop wait group.
	go func() {
		if err := a.hookServer.Serve(a.hookLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			a.logger.Warn("loopback hook server stopped", "error", err)
		}
	}()
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		a.promptingSvc.RunSweeper(runCtx)
	}()
	a.wg.Add(1)
	go a.notesLoop(runCtx)
	a.wg.Add(1)
	go a.listSummaryLoop(runCtx)
	a.wg.Add(1)
	go a.adminEventsLoop(runCtx)

	a.ready.Store(true)
	return nil
}

func (a *App) notesLoop(ctx context.Context) {
	defer a.wg.Done()
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			nowMs := time.Now().UnixMilli()
			_, _ = a.notes.RequeueStaleNotes(sctx, 120000, nowMs)
			_, _ = a.notes.Sweep(sctx, nowMs)
			cancel()
		}
	}
}

func (a *App) listSummaryLoop(ctx context.Context) {
	defer a.wg.Done()
	ch, cancelSub := a.syncEngine.SubscribeListSummary(256)
	defer cancelSub()
	for {
		select {
		case <-ctx.Done():
			return
		case f, ok := <-ch:
			if !ok {
				return
			}
			raw, err := json.Marshal(f.Payload)
			if err != nil {
				continue
			}
			env := protocol.Envelope{
				Type:      f.Type,
				RequestID: f.RequestID,
				Channel:   protocol.ChannelSync,
				Payload:   raw,
			}
			if h := a.hubPtr.Load(); h != nil {
				h.BroadcastAll(env)
			}
		}
	}
}

func (a *App) adminEventsLoop(ctx context.Context) {
	defer a.wg.Done()
	ch, unsub := a.adminSvc.Events().Subscribe(128)
	defer unsub()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if h := a.hubPtr.Load(); h != nil {
				h.PushAdminEvent(a.governanceEventToMap(ev))
			}
		}
	}
}

func (a *App) deliverSyncFrame(clientID string, frame gwsync.Frame) bool {
	h := a.hubPtr.Load()
	if h == nil {
		return false
	}
	ch := protocol.Channel(frame.Channel)
	if ch == "" {
		ch = protocol.ChannelSync
	}
	return h.SendToClientOut(clientID, gatewayws.OutFrame{
		Type:      frame.Type,
		Channel:   ch,
		RequestID: frame.RequestID,
		Payload:   frame.Payload,
	})
}

// ListenAndServe binds cfg.Server.ListenAddr, writes <data_dir>/gateway_endpoint
// and serves Handler until ctx is cancelled or the server fails.
func (a *App) ListenAndServe(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	serveCtx, serveCancel := context.WithCancel(ctx)
	defer serveCancel()
	a.serveMu.Lock()
	a.serveCancel = serveCancel
	a.serveMu.Unlock()
	if err := a.Start(serveCtx); err != nil {
		_ = a.Close()
		return err
	}
	ln, err := net.Listen("tcp", a.cfg.Server.ListenAddr)
	if err != nil {
		_ = a.Close()
		return fmt.Errorf("listen %s: %w", a.cfg.Server.ListenAddr, err)
	}
	addrs := ResolveAdvertisedAddresses(ln.Addr().String())
	a.setAdvertised(addrs)
	a.setBaseURL(addrs.LocalURL)
	if err := os.WriteFile(filepath.Join(a.dataDir, gatewayEndpointFilename), []byte(addrs.PrimaryURL+"\n"), 0o600); err != nil {
		_ = ln.Close()
		_ = a.Close()
		return fmt.Errorf("write gateway endpoint file: %w", err)
	}
	srv := &http.Server{Handler: a.handler, ReadHeaderTimeout: 10 * time.Second}
	a.httpMu.Lock()
	a.httpServer = srv
	a.httpLn = ln
	a.httpMu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		a.logger.Info("kimimi-gateway listening", "addr", ln.Addr().String(), "instance_id", a.instanceID)
		errCh <- srv.Serve(ln)
	}()
	if a.onListening != nil {
		a.emitStartupSummary(serveCtx, addrs)
	}
	_ = supervisor.SdNotify("READY=1")
	go supervisor.NotifyWatchdogTicker(serveCtx)

	select {
	case <-serveCtx.Done():
		_ = a.Close()
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}
		case <-time.After(2 * time.Second):
		}
		return nil
	case err := <-errCh:
		_ = a.Close()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (a *App) handleSupervisorStop(w http.ResponseWriter, r *http.Request) {
	tok := os.Getenv("KIMIMI_SUPERVISOR_TOKEN")
	if tok == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "disabled"})
		return
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() || subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Supervisor-Token")), []byte(tok)) != 1 {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "forbidden"})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"stopping": true})
	go func() {
		time.Sleep(60 * time.Millisecond)
		a.serveMu.Lock()
		cancel := a.serveCancel
		a.serveMu.Unlock()
		if cancel != nil {
			cancel()
		}
	}()
}

func (a *App) emitStartupSummary(ctx context.Context, addrs AdvertisedAddresses) {
	summary := StartupSummary{
		BindAddr:         addrs.BindAddr,
		LoopbackURL:      addrs.LoopbackURL,
		LANURLs:          append([]string(nil), addrs.LANURLs...),
		PrimaryURL:       addrs.PrimaryURL,
		AllInterfaceURLs: append([]InterfaceURLInfo(nil), addrs.InterfaceURLs...),
		LoopbackOnly:     addrs.LoopbackOnly,
		Version:          version.Version,
	}
	statusCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	needs, err := a.authSvc.BootstrapStatus(statusCtx)
	if err != nil {
		a.logger.Warn("read bootstrap status failed", "error", err)
	} else {
		summary.NeedsBootstrap = needs
	}
	if summary.NeedsBootstrap {
		summary.BootstrapFilePath = filepath.Join(a.dataDir, auth.BootstrapTokenFilename)
		if raw, rerr := os.ReadFile(summary.BootstrapFilePath); rerr == nil {
			summary.BootstrapCode = strings.TrimSpace(string(raw))
		}
	}
	a.onListening(summary)
}

// Close gracefully stops every subsystem in the documented order. It is
// idempotent and safe to call multiple times.
func (a *App) Close() error {
	var retErr error
	a.closeOnce.Do(func() {
		if a == nil {
			return
		}
		a.ready.Store(false)
		_ = supervisor.SdNotify("STOPPING=1")

		// 1. Stop accepting new HTTP/WS traffic.
		a.httpMu.Lock()
		srv := a.httpServer
		a.httpMu.Unlock()
		if srv != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := srv.Shutdown(shutdownCtx); err != nil {
				_ = srv.Close()
			}
			cancel()
		}

		// 2. Disconnect downstream WS clients.
		if a.hub != nil {
			_ = a.hub.Close()
		}

		// 3. Stop internal loops (sweepers, list broadcast, notes, admin events).
		a.runMu.Lock()
		cancel := a.runCancel
		a.runMu.Unlock()
		if cancel != nil {
			cancel()
		}
		waitGroupTimeout(&a.wg, 5*time.Second)

		// 4. Stop River workers and wait for in-flight jobs.
		if a.riverClient != nil {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 8*time.Second)
			if err := jobs.StopAndWait(stopCtx, a.riverClient); err != nil {
				retErr = errors.Join(retErr, err)
			}
			stopCancel()
		}

		// 5. Close collab rooms and sync engine, sessions background drivers.
		if a.roomMgr != nil {
			if err := a.roomMgr.Close(); err != nil {
				retErr = errors.Join(retErr, err)
			}
		}
		if a.syncEngine != nil {
			_ = a.syncEngine.Close()
		}
		if a.sessionsSvc != nil {
			a.sessionsSvc.Close()
		}

		// 6. Stop loopback hook server, hook handler and healer.
		if a.hookServer != nil {
			hookCtx, hookCancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = a.hookServer.Shutdown(hookCtx)
			hookCancel()
		}
		if a.hookLn != nil {
			_ = a.hookLn.Close()
		}
		if a.hookHandler != nil {
			a.hookHandler.Close()
		}
		if a.healer != nil {
			a.healer.Close()
		}

		// 7. Close upstream WS pool and HTTP client.
		if a.pool != nil {
			a.pool.Close()
		}
		if a.upClient != nil {
			a.upClient.Close()
		}

		// 8. Stop lock manager timing wheel.
		if a.lockMgr != nil {
			a.lockMgr.Close()
		}

		// 9. Supervisor: managed children are stopped, external endpoints are
		// only detached (never signalled).
		if a.sup != nil {
			supCtx, supCancel := context.WithTimeout(context.Background(), 5*time.Second)
			if strings.EqualFold(a.cfg.Supervisor.Mode, "managed") || strings.EqualFold(a.cfg.Supervisor.Mode, "adopt") {
				if err := a.sup.Close(supCtx); err != nil {
					retErr = errors.Join(retErr, err)
				}
			} else {
				_ = a.sup.Close(supCtx)
			}
			supCancel()
		}

		if a.attSvc != nil {
			a.attSvc.Close()
		}
		if a.adminSvc != nil {
			a.adminSvc.Close()
		}

		// 10. Close DB and release the single-instance flock.
		if a.st != nil {
			if err := a.st.Close(); err != nil {
				retErr = errors.Join(retErr, err)
			}
		}
		if a.flock != nil {
			if err := a.flock.Unlock(); err != nil {
				retErr = errors.Join(retErr, err)
			}
			_ = a.flock.Close()
		}
	})
	return retErr
}

func (a *App) buildHandler() (http.Handler, error) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	httpRequests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "kimimi_gateway",
		Name:      "http_requests_total",
		Help:      "Total HTTP requests processed by kimimi-gateway.",
	}, []string{"method", "path", "status"})
	httpDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "kimimi_gateway",
		Name:      "http_request_duration_seconds",
		Help:      "HTTP request latency in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"method", "path"})
	reg.MustRegister(httpRequests, httpDuration)

	r := chi.NewRouter()
	r.Use(metricsMiddleware(httpRequests, httpDuration))

	r.Get("/healthz", func(w http.ResponseWriter, req *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": version.Version})
	})
	r.Post("/internal/supervisor/stop", a.handleSupervisorStop)
	r.Get("/readyz", func(w http.ResponseWriter, req *http.Request) {
		if !a.ready.Load() || !a.migrations || a.st == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status": "not_ready",
				"checks": map[string]any{"database": "unknown", "migrations": map[bool]string{true: "ok", false: "pending"}[a.migrations]},
			})
			return
		}
		pingCtx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
		defer cancel()
		if err := a.st.SQLDB().PingContext(pingCtx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status": "not_ready",
				"checks": map[string]any{"database": "unreachable", "migrations": "ok"},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ready",
			"checks": map[string]any{"database": "ok", "migrations": "ok"},
		})
	})
	r.Get("/connect", handleConnectLandingPage)
	r.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	r.Get("/api/v1/gateway/info", func(w http.ResponseWriter, req *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"code": 0, "msg": "ok",
			"data": map[string]any{
				"gateway_version":             version.Version,
				"gateway_instance_id":         a.instanceID,
				"instance_name":               instancename.DisplayName(a.instanceID),
				"hostname":                    instancename.Hostname(),
				"sync_protocol_version":       version.SyncProtocolVersion,
				"min_supported_sync_protocol": 1,
			},
		})
	})

	userFromReq := func(req *http.Request) (tenancy.Principal, bool) {
		return auth.UserFromContext(req.Context())
	}

	// Auth handler owns its own middleware-protected group (me, change-password,
	// admin invites) and its public bootstrap/login/refresh/register routes.
	if err := mergeHandler(r, auth.NewHandler(a.authSvc)); err != nil {
		return nil, err
	}

	previewHandler := preview.NewHandler(a.previewSvc)
	// Preview file download is ticket-authenticated (no JWT header required).
	r.Method(http.MethodGet, "/api/v1/preview/file", previewHandler)

	// WebSocket endpoint authenticates via Authorization header or the
	// kimi-code.bearer.<jwt> subprotocol, so it sits outside RequireAuth.
	wsHandler := gatewayws.NewHTTPHandler(a.hub)
	r.Method(http.MethodGet, "/api/v1/ws", wsHandler)

	var buildErr error
	r.Group(func(pr chi.Router) {
		pr.Use(auth.RequireAuth(a.tokens))

		if err := mergeHandler(pr, projects.NewHandler(a.projectsSvc, userFromReq)); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, sessions.NewHandler(a.sessionsSvc, sessions.WithUserFromRequest(userFromReq))); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, interactions.NewHandler(a.interactionsSvc, userFromReq)); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, prompting.NewHandler(a.promptingSvc, userFromReq)); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, attachments.NewHandler(a.attSvc, userFromReq)); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, adminapi.NewHandler(a.adminSvc, userFromReq)); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, selfupdate.NewAdminHandler(a.selfUpdateCtrl, userFromReq)); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, newModelAdminProxyRouter(modelAdminProxyConfig{
			userFromReq: userFromReq,
			upstream:    a.upClient,
		})); err != nil {
			buildErr = err
			return
		}
		if err := mergeHandler(pr, permadmin.NewHandler(permadmin.Config{
			Store:       a.aclStore,
			Resolver:    a.resolver,
			UserFromReq: userFromReq,
		})); err != nil {
			buildErr = err
			return
		}
		syncHTTP := gwsync.NewHTTPHandler(a.syncEngine, userFromReq)
		if registrar, ok := syncHTTP.(interface{ RegisterRoutes(chi.Router) }); ok {
			registrar.RegisterRoutes(pr)
		} else {
			buildErr = fmt.Errorf("httpapi: sync handler %T cannot register routes", syncHTTP)
			return
		}
		pr.Method(http.MethodPost, "/api/v1/preview/manifest", previewHandler)

		mgmtHandler, err := autorecover.NewManagementHandler(autorecover.ManagementConfig{
			Healer:      a.healer,
			Notes:       a.notes,
			UserFromReq: userFromReq,
		}, autorecover.WithResolver(a.resolver))
		if err != nil {
			buildErr = err
			return
		}
		pr.Method(http.MethodGet, "/api/v1/sessions/{sid}/recovery-state", mgmtHandler)
		pr.Method(http.MethodPost, "/api/v1/sessions/{sid}/recovery:trigger", mgmtHandler)
		pr.Method(http.MethodPost, "/api/v1/sessions/{sid}/recovery:reset", mgmtHandler)

		// Explicitly whitelisted upstream read-only proxy route.
		pr.Get("/api/v1/meta", a.handleMetaProxy)
	})
	if buildErr != nil {
		return nil, buildErr
	}

	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/v1" || strings.HasPrefix(req.URL.Path, "/api/v1/") {
			writeEnvelope(w, req, http.StatusForbidden, protocol.CodeProxyRouteForbidden, "proxy route forbidden", nil,
				map[string]any{"reason": "PROXY_ROUTE_FORBIDDEN"})
			return
		}
		writeEnvelope(w, req, http.StatusNotFound, 40400, "route not found", nil,
			map[string]any{"reason": "ROUTE_NOT_FOUND"})
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusMethodNotAllowed, 40500, "method not allowed", nil,
			map[string]any{"reason": "METHOD_NOT_ALLOWED"})
	})
	return r, nil
}

func (a *App) handleMetaProxy(w http.ResponseWriter, r *http.Request) {
	resp, err := a.upClient.Do(r.Context(), http.MethodGet, "/api/v1/meta", nil, nil)
	if err != nil {
		writeEnvelope(w, r, http.StatusBadGateway, 50201, "upstream unreachable", nil,
			map[string]any{"reason": "UPSTREAM_UNREACHABLE"})
		return
	}
	if resp == nil {
		writeEnvelope(w, r, http.StatusBadGateway, 50201, "upstream unreachable", nil,
			map[string]any{"reason": "UPSTREAM_UNREACHABLE"})
		return
	}
	if len(resp.RawBody) > 0 && json.Valid(resp.RawBody) {
		body := decorateMetaBody(resp.RawBody, a.instanceID)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		status := resp.HTTPStatus
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_, _ = w.Write(body)
		return
	}
	status := resp.HTTPStatus
	if status == 0 {
		status = http.StatusOK
	}
	writeEnvelope(w, r, status, resp.Code, resp.Msg, json.RawMessage(resp.Data), nil)
}

func decorateMetaBody(raw []byte, instanceID string) []byte {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var env map[string]any
	if err := dec.Decode(&env); err != nil {
		return raw
	}
	data, ok := env["data"].(map[string]any)
	if !ok {
		return raw
	}
	data["instance_name"] = instancename.DisplayName(instanceID)
	data["hostname"] = instancename.Hostname()
	encoded, err := json.Marshal(env)
	if err != nil {
		return raw
	}
	return encoded
}

func resolveUpstreamTokenPath(cfg config.Config) string {
	home := strings.TrimSpace(expandHome(cfg.Upstream.HomeDir))
	if home == "" {
		for _, kv := range cfg.Supervisor.ExtraEnv {
			if k, v, ok := strings.Cut(kv, "="); ok && k == "KIMI_CODE_HOME" && strings.TrimSpace(v) != "" {
				home = strings.TrimSpace(expandHome(v))
				break
			}
		}
	}
	if home == "" {
		if v := strings.TrimSpace(os.Getenv("KIMI_CODE_HOME")); v != "" {
			home = expandHome(v)
		}
	}
	if home == "" {
		home = expandHome("~/.kimi-code")
	}
	return filepath.Join(home, "server.token")
}

func resolveAutoRecoveryConfigPath(cfg config.Config) string {
	if p := strings.TrimSpace(expandHome(cfg.AutoRecovery.ConfigPath)); p != "" {
		return p
	}
	if home := strings.TrimSpace(expandHome(cfg.Upstream.HomeDir)); home != "" {
		return filepath.Join(home, "config.toml")
	}
	return expandHome("~/.kimi-code/config.toml")
}

func buildSupervisorConfig(cfg config.Config, tokenPath string, logger *slog.Logger) (supervisor.Config, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Supervisor.Mode))
	if mode == "" {
		mode = "external"
	}
	u, err := url.Parse(strings.TrimSpace(cfg.Upstream.BaseURL))
	if err != nil {
		return supervisor.Config{}, err
	}
	host := u.Hostname()
	port := 0
	if p := u.Port(); p != "" {
		if n, perr := strconv.Atoi(p); perr == nil {
			port = n
		}
	}
	if port <= 0 {
		port = 58627
	}
	if host == "" || !isLoopbackHostName(host) {
		host = "127.0.0.1"
	}
	return supervisor.Config{
		Mode:        supervisor.Mode(mode),
		KimiBinary:  cfg.Supervisor.KimiBinary,
		Port:        port,
		Host:        host,
		ExtraArgs:   append([]string(nil), cfg.Supervisor.Args...),
		ExtraEnv:    append([]string(nil), cfg.Supervisor.ExtraEnv...),
		KimiHomeDir: expandHome(cfg.Upstream.HomeDir),
		TokenPath:   tokenPath,
		StopGrace:   cfg.Supervisor.StopGrace,
		Logger:      logger,
	}, nil
}

func isLoopbackHostName(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func sessionsListOptions() sessions.ListOptions {
	return sessions.ListOptions{PageSize: "200"}
}

func metricsMiddleware(counter *prometheus.CounterVec, hist *prometheus.HistogramVec) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)
			path := r.URL.Path
			if len(path) > 64 {
				path = path[:64]
			}
			counter.WithLabelValues(r.Method, path, fmt.Sprint(sw.status)).Inc()
			hist.WithLabelValues(r.Method, path).Observe(time.Since(start).Seconds())
		})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (s *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := s.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return hj.Hijack()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	rid := ""
	if r != nil {
		rid = strings.TrimSpace(r.Header.Get("X-Request-ID"))
	}
	if rid == "" || len(rid) > 128 {
		rid = ulid.Make().String()
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Request-ID", rid)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code":       code,
		"msg":        msg,
		"data":       data,
		"request_id": rid,
		"details":    details,
	})
}

func loadOrCreateSecret(path string, n int) ([]byte, error) {
	if raw, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(raw))) >= n {
		return []byte(strings.TrimSpace(string(raw))), nil
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	encoded := hex.EncodeToString(buf)
	if err := os.WriteFile(path, []byte(encoded+"\n"), 0o600); err != nil {
		return nil, err
	}
	return []byte(encoded), nil
}

func loadOrCreateInstanceID(dataDir string) (string, error) {
	p := filepath.Join(dataDir, instanceIDFilename)
	if raw, err := os.ReadFile(p); err == nil {
		s := strings.TrimSpace(string(raw))
		if s != "" {
			return s, nil
		}
	}
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	id := fmt.Sprintf("gw_%d_%s", time.Now().UnixMilli(), hex.EncodeToString(buf))
	if err := os.WriteFile(p, []byte(id+"\n"), 0o600); err != nil {
		return "", err
	}
	return id, nil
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

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	if !strings.ContainsAny(s, " \t\n'\"\\$`!&|;()<>*?[]{}#~") {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func waitGroupTimeout(wg *sync.WaitGroup, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}
