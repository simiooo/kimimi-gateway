package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/gofrs/flock"
)

// ErrDataDirLocked is returned when another Gateway process already holds the
// single-instance lock for the data directory.
var ErrDataDirLocked = errors.New("store: data directory is locked by another gateway instance")

const lockFileName = "kimi-gateway.lock"

// AcquireDataDirLock enforces the single-Gateway-per-data-dir rule described in
// docs/PLAN.md §22.16(B)(1). It must be called by the process entrypoint
// BEFORE opening the database, running migrations or starting River; the
// returned flock handle must be kept for the process lifetime and released with
// Unlock (or automatically by the OS on process exit).
func AcquireDataDirLock(dataDir string) (*flock.Flock, error) {
	if dataDir == "" {
		return nil, errors.New("store: data dir is required for single-instance lock")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("store: create data dir for lock: %w", err)
	}
	path := filepath.Join(dataDir, lockFileName)
	fl := flock.New(path)
	locked, err := fl.TryLock()
	if err != nil {
		_ = fl.Close()
		return nil, fmt.Errorf("store: acquire data dir lock %s: %w", path, err)
	}
	if !locked {
		_ = fl.Close()
		return nil, fmt.Errorf("%w: %s", ErrDataDirLocked, path)
	}
	return fl, nil
}
