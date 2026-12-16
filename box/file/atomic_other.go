//go:build !linux && !windows

package file

import (
	"crypto/sha256"
	"errors"
	"os"
)

var errUnsupported = errors.New("secure file replacement requires Linux or Windows")

// CheckPermissions reports that permission checks are unavailable on this platform.
func CheckPermissions(string, string) error { return errUnsupported }

func tempLike(string, string) (*os.File, error)       { return nil, errUnsupported }
func move(string, string, bool) error                 { return errUnsupported }
func replace(string, string, [sha256.Size]byte) error { return errUnsupported }

// SyncParent reports that directory syncing is unsupported on this platform.
func SyncParent(string) error { return errUnsupported }
