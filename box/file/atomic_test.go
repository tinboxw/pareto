//go:build linux || windows

package file

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCreateAtomic(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	path := filepath.Join(dir, "new")
	require.NoError(t, os.WriteFile(source, []byte("original"), 0600))
	failed := errors.New("prepare failed")
	err := CreateAtomic(path, source, func(tmp string) error {
		require.NoFileExists(t, path)
		require.NoError(t, CheckPermissions(source, tmp))
		return failed
	})
	require.ErrorIs(t, err, failed)
	require.NoFileExists(t, path)

	write := func(value string) error {
		return CreateAtomic(path, source, func(tmp string) error {
			return os.WriteFile(tmp, []byte(value), 0600)
		})
	}
	require.NoError(t, write("first"))
	require.ErrorIs(t, write("second"), os.ErrExist)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first", string(got))
	require.NoError(t, CheckPermissions(source, path))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestReplaceIfUnchanged(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "source")
	first := []byte("first")
	require.NoError(t, os.WriteFile(path, first, 0600))
	before := sha256.Sum256(first)
	require.NoError(t, ReplaceIfUnchanged(path, before, []byte("second")))
	require.NoError(t, SyncParent(path))
	require.ErrorIs(t, ReplaceIfUnchanged(path, before, []byte("stale")), ErrChanged)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "second", string(got))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}
