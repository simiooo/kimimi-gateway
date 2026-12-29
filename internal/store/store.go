// Package store provides the Gateway database layer: connection setup, SQL
// migrations, ACL persistence, idempotency records and the prompt outbox.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	"github.com/uptrace/bun/driver/sqliteshim"
)

// Config configures a Store connection.
type Config struct {
	Driver       string // "sqlite" (default) | "postgres"
	DSN          string
	DataDir      string
	MaxOpenConns int
	MaxIdleConns int
}

const sqlitePragmas = "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate"

// Store owns the shared database/sql pool and the Bun wrapper. SQLite uses a
// single write connection by default so Bun transactions and River share the
// same connection safely.
type Store struct {
	driver string
	sqldb  *sql.DB
	db     *bun.DB
}

// Open opens the database and prepares the shared pool. Migrations are not run
// here; call RunMigrations before serving traffic.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	driver := strings.ToLower(strings.TrimSpace(cfg.Driver))
	if driver == "" {
		driver = "sqlite"
	}
	switch driver {
	case "sqlite":
		dsn := cfg.DSN
		if dsn == "" {
			if strings.TrimSpace(cfg.DataDir) == "" {
				return nil, errors.New("store: sqlite requires DSN or DataDir")
			}
			if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
				return nil, fmt.Errorf("store: create data dir: %w", err)
			}
			dsn = filepath.Join(cfg.DataDir, "gateway.db")
		}
		if !strings.HasPrefix(dsn, "file:") {
			dsn = "file:" + dsn
		}
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		fullDSN := dsn + sep + sqlitePragmas
		sqldb, err := sql.Open(sqliteshim.ShimName, fullDSN)
		if err != nil {
			return nil, fmt.Errorf("store: open sqlite: %w", err)
		}
		maxOpen := cfg.MaxOpenConns
		if maxOpen <= 0 {
			maxOpen = 1
		}
		maxIdle := cfg.MaxIdleConns
		if maxIdle <= 0 {
			maxIdle = maxOpen
		}
		if maxIdle > maxOpen {
			maxIdle = maxOpen
		}
		sqldb.SetMaxOpenConns(maxOpen)
		sqldb.SetMaxIdleConns(maxIdle)
		if err := sqldb.PingContext(ctx); err != nil {
			_ = sqldb.Close()
			return nil, fmt.Errorf("store: ping sqlite: %w", err)
		}
		return &Store{
			driver: "sqlite",
			sqldb:  sqldb,
			db:     bun.NewDB(sqldb, sqlitedialect.New()),
		}, nil

	case "postgres":
		if strings.TrimSpace(cfg.DSN) == "" {
			return nil, errors.New("store: postgres requires DSN")
		}
		sqldb, err := sql.Open("pgx", cfg.DSN)
		if err != nil {
			return nil, fmt.Errorf("store: open postgres: %w", err)
		}
		maxOpen := cfg.MaxOpenConns
		if maxOpen <= 0 {
			maxOpen = 20
		}
		maxIdle := cfg.MaxIdleConns
		if maxIdle <= 0 {
			maxIdle = 4
		}
		sqldb.SetMaxOpenConns(maxOpen)
		sqldb.SetMaxIdleConns(maxIdle)
		sqldb.SetConnMaxLifetime(30 * time.Minute)
		if err := sqldb.PingContext(ctx); err != nil {
			_ = sqldb.Close()
			return nil, fmt.Errorf("store: ping postgres: %w", err)
		}
		return &Store{
			driver: "postgres",
			sqldb:  sqldb,
			db:     bun.NewDB(sqldb, pgdialect.New()),
		}, nil

	default:
		return nil, fmt.Errorf("store: unsupported database driver %q", cfg.Driver)
	}
}

// Close closes the underlying database pool.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	if s.db != nil {
		return s.db.Close()
	}
	if s.sqldb != nil {
		return s.sqldb.Close()
	}
	return nil
}

// Bun returns the Bun DB handle.
func (s *Store) Bun() *bun.DB {
	if s == nil {
		return nil
	}
	return s.db
}

// SQLDB returns the shared database/sql pool used by River and Bun.
func (s *Store) SQLDB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.sqldb
}

// Driver returns the normalized driver name ("sqlite" or "postgres").
func (s *Store) Driver() string {
	if s == nil {
		return ""
	}
	return s.driver
}
