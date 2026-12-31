package config

import (
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server       ServerConfig       `yaml:"server"`
	Database     DatabaseConfig     `yaml:"database"`
	Upstream     UpstreamConfig     `yaml:"upstream"`
	Tenancy      TenancyConfig      `yaml:"tenancy"`
	Projects     ProjectsConfig     `yaml:"projects"`
	Media        MediaConfig        `yaml:"media"`
	Auth         AuthConfig         `yaml:"auth"`
	Supervisor   SupervisorConfig   `yaml:"supervisor"`
	AutoRecovery AutoRecoveryConfig `yaml:"auto_recovery"`
}

// AutoRecoveryConfig tunes the context-overflow auto recovery subsystem.
// Pointer booleans keep the secure/useful plan defaults while still allowing
// users to opt out explicitly in YAML.
type AutoRecoveryConfig struct {
	// Enabled defaults to true when omitted (nil); set false to disable auto
	// recovery globally (maps to autorecover.Config.DisableGlobally).
	Enabled *bool `yaml:"enabled"`
	// ManageHooks defaults to false: Gateway never rewrites the upstream
	// config.toml hooks block unless explicitly enabled.
	ManageHooks bool `yaml:"manage_hooks"`
	// ConfigPath overrides the upstream config.toml path used when
	// ManageHooks is true. Empty falls back to
	// <upstream.home_dir>/config.toml, then ~/.kimi-code/config.toml.
	ConfigPath string `yaml:"config_path"`
	// AutoOnStopFailure defaults to true when omitted (nil); set false to
	// disable the StopFailure -> Healer callback.
	AutoOnStopFailure *bool `yaml:"auto_on_stop_failure"`
}

// AutoRecoveryEnabled reports whether auto recovery is enabled globally.
func (a AutoRecoveryConfig) AutoRecoveryEnabled() bool {
	return a.Enabled == nil || *a.Enabled
}

// StopFailureAutoRecoveryEnabled reports whether StopFailure hook events
// trigger the recovery healer.
func (a AutoRecoveryConfig) StopFailureAutoRecoveryEnabled() bool {
	return a.AutoOnStopFailure == nil || *a.AutoOnStopFailure
}

type ServerConfig struct {
	ListenAddr      string   `yaml:"listen_addr"`
	DataDir         string   `yaml:"data_dir"`
	TrustedProxies  []string `yaml:"trusted_proxies"`
	MaxRequestBytes int64    `yaml:"max_request_bytes"`
}

type DatabaseConfig struct {
	Driver       string `yaml:"driver"`
	DSN          string `yaml:"dsn"`
	MaxOpenConns int    `yaml:"max_open_conns"`
	MaxIdleConns int    `yaml:"max_idle_conns"`
}

type UpstreamConfig struct {
	BaseURL        string        `yaml:"base_url"`
	HomeDir        string        `yaml:"home_dir"`
	RequestTimeout time.Duration `yaml:"request_timeout"`
	WSShards       int           `yaml:"ws_shards"`
}

type TenancyConfig struct {
	UnclaimedPolicy string `yaml:"unclaimed_policy"` // admin_only (default) | viewer | open | owner:<user_id>
}

type ProjectsConfig struct {
	AllowedParentRoots []string `yaml:"allowed_parent_roots"`
}

type MediaConfig struct {
	MaxUploadMB int64 `yaml:"max_upload_mb"`
}

type AuthConfig struct {
	AccessTokenTTL    time.Duration `yaml:"access_token_ttl"`
	RefreshTokenTTL   time.Duration `yaml:"refresh_token_ttl"`
	SigningSecretFile string        `yaml:"signing_secret_file"`
}

type SupervisorConfig struct {
	Mode       string        `yaml:"mode"` // managed | external
	KimiBinary string        `yaml:"kimi_binary"`
	Args       []string      `yaml:"args"`
	ExtraEnv   []string      `yaml:"extra_env"`
	StopGrace  time.Duration `yaml:"stop_grace"`
}

func Default() Config {
	return Config{
		Server: ServerConfig{
			ListenAddr:      "0.0.0.0:18800",
			DataDir:         "~/.kimi-gateway",
			TrustedProxies:  []string{"127.0.0.1/32"},
			MaxRequestBytes: 210 << 20,
		},
		Database:     DatabaseConfig{Driver: "sqlite", MaxOpenConns: 1, MaxIdleConns: 4},
		Upstream:     UpstreamConfig{BaseURL: "http://127.0.0.1:58627", RequestTimeout: 30 * time.Second, WSShards: 4},
		Tenancy:      TenancyConfig{UnclaimedPolicy: "admin_only"},
		Media:        MediaConfig{MaxUploadMB: 200},
		Auth:         AuthConfig{AccessTokenTTL: 15 * time.Minute, RefreshTokenTTL: 30 * 24 * time.Hour},
		Supervisor:   SupervisorConfig{Mode: "external", KimiBinary: "kimi", StopGrace: 10 * time.Second},
		AutoRecovery: AutoRecoveryConfig{ManageHooks: false},
	}
}

func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, err
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config yaml: %w", err)
		}
	}
	return cfg, cfg.Validate()
}

func (c *Config) Validate() error {
	if c.Database.Driver != "sqlite" && c.Database.Driver != "postgres" {
		return fmt.Errorf("unsupported database.driver %q", c.Database.Driver)
	}
	if c.Tenancy.UnclaimedPolicy == "" {
		return errors.New("tenancy.unclaimed_policy must not be empty")
	}
	if c.Media.MaxUploadMB <= 0 {
		return errors.New("media.max_upload_mb must be positive")
	}
	switch c.Supervisor.Mode {
	case "", "managed", "external", "adopt":
	default:
		return fmt.Errorf("unsupported supervisor.mode %q", c.Supervisor.Mode)
	}
	return nil
}
