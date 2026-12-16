// Package file creates and replaces files atomically while preserving access permissions.
package file

import (
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// ErrChanged indicates that the target no longer has the expected contents.
var ErrChanged = errors.New("file content changed")

// CreateAtomic creates path with the permissions of source without overwriting an existing file.
// The prepare callback must write, sync and close the temporary file.
func CreateAtomic(path, source string, prepare func(string) error) error {
	tmp, err := tempLike(filepath.Dir(path), source)
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = prepare(tmp.Name()); err != nil {
		return err
	}
	if err = move(tmp.Name(), path, false); err != nil {
		return err
	}
	return SyncParent(path)
}

// ReplaceIfUnchanged replaces path only if its contents still match before.
// Call SyncParent before committing related state, including during recovery.
func ReplaceIfUnchanged(path string, before [sha256.Size]byte, data []byte) error {
	tmp, err := tempLike(filepath.Dir(path), path)
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return replace(tmp.Name(), path, before)
}

// Close our own read handle before attempting a replacement on Windows.
func verifyContent(source *os.File, before [sha256.Size]byte) error {
	defer source.Close()
	current, err := io.ReadAll(source)
	if err != nil {
		return err
	}
	if sha256.Sum256(current) != before {
		return ErrChanged
	}
	return nil
}
