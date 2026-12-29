package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"

	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/uptrace/bun/migrate"
)

//go:embed migrations/sqlite/*.sql migrations/postgres/*.sql
var migrationFS embed.FS

func loadMigrations(driverName string) (*migrate.Migrations, error) {
	sub, err := fs.Sub(migrationFS, "migrations/"+driverName)
	if err != nil {
		return nil, fmt.Errorf("store: migration fs %s: %w", driverName, err)
	}
	migs := migrate.NewMigrations()
	if err := migs.Discover(sub); err != nil {
		return nil, fmt.Errorf("store: discover migrations %s: %w", driverName, err)
	}
	return migs, nil
}

// RunMigrations applies River's own queue migrations and then the Bun business
// migrations for the store's dialect. It is idempotent and safe to call on
// every startup (applied migrations are skipped).
func RunMigrations(ctx context.Context, s *Store) error {
	if s == nil || s.sqldb == nil || s.db == nil {
		return errors.New("store: nil store")
	}
	switch s.Driver() {
	case "sqlite":
		mig, err := rivermigrate.New(riversqlite.New(s.SQLDB()), nil)
		if err != nil {
			return fmt.Errorf("store: init river sqlite migrator: %w", err)
		}
		if _, err := mig.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
			return fmt.Errorf("store: river sqlite migrate: %w", err)
		}
	case "postgres":
		mig, err := rivermigrate.New(riverdatabasesql.New(s.SQLDB()), nil)
		if err != nil {
			return fmt.Errorf("store: init river postgres migrator: %w", err)
		}
		if _, err := mig.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
			return fmt.Errorf("store: river postgres migrate: %w", err)
		}
	default:
		return fmt.Errorf("store: unsupported driver %q", s.Driver())
	}

	migs, err := loadMigrations(s.Driver())
	if err != nil {
		return err
	}
	migrator := migrate.NewMigrator(s.Bun(), migs)
	if err := migrator.Init(ctx); err != nil {
		return fmt.Errorf("store: init bun migrator: %w", err)
	}
	if err := migrator.Lock(ctx); err != nil {
		return fmt.Errorf("store: lock bun migrator: %w", err)
	}
	defer func() {
		_ = migrator.Unlock(context.Background())
	}()
	if _, err := migrator.Migrate(ctx); err != nil {
		return fmt.Errorf("store: bun migrate: %w", err)
	}
	return nil
}
