package store

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAcquireDataDirLockSingleInstance(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "gateway-data")

	lock1, err := AcquireDataDirLock(dir)
	require.NoError(t, err)
	info, err := os.Stat(dir)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm())

	_, err = AcquireDataDirLock(dir)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrDataDirLocked)

	require.NoError(t, lock1.Unlock())

	lock2, err := AcquireDataDirLock(dir)
	require.NoError(t, err)
	require.NoError(t, lock2.Unlock())

	_, err = AcquireDataDirLock("")
	require.Error(t, err)
}
