package file

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

func tempLike(dir, source string) (*os.File, error) {
	info, err := os.Stat(source)
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, ".pareto-atomic-*")
	if err != nil {
		return nil, err
	}
	st := info.Sys().(*syscall.Stat_t)
	if err = f.Chown(int(st.Uid), int(st.Gid)); err == nil {
		err = copyACL(source, f)
	}
	if err == nil {
		err = f.Chmod(info.Mode().Perm())
	}
	if err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return nil, err
	}
	return f, nil
}

// Prefer the original ACL over the one inherited from the temporary directory.
func copyACL(src string, f *os.File) error {
	const attr = "system.posix_acl_access"
	acl, err := accessACL(src)
	if err != nil {
		return err
	}
	if acl == nil {
		err = unix.Fremovexattr(int(f.Fd()), attr)
		if errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) {
			return nil
		}
		return err
	}
	return unix.Fsetxattr(int(f.Fd()), attr, acl, 0)
}

func accessACL(src string) ([]byte, error) {
	const attr = "system.posix_acl_access"
	size, err := unix.Getxattr(src, attr, nil)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENODATA) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	acl := make([]byte, size)
	n, err := unix.Getxattr(src, attr, acl)
	if err != nil {
		return nil, err
	}
	return acl[:n], nil
}

// CheckPermissions compares owner, group and access permissions.
func CheckPermissions(src, path string) error {
	a, err := os.Stat(src)
	if err != nil {
		return err
	}
	b, err := os.Lstat(path)
	if err != nil {
		return err
	}
	s, t := a.Sys().(*syscall.Stat_t), b.Sys().(*syscall.Stat_t)
	if !b.Mode().IsRegular() || a.Mode().Perm() != b.Mode().Perm() || s.Uid != t.Uid || s.Gid != t.Gid {
		return errors.New("file permissions differ")
	}
	x, err := accessACL(src)
	if err != nil {
		return err
	}
	y, err := accessACL(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(x, y) {
		return errors.New("file ACLs differ")
	}
	return nil
}

func move(from, to string, replace bool) error {
	if !replace {
		return os.Link(from, to)
	}
	return os.Rename(from, to)
}

func replace(tmp, path string, before [sha256.Size]byte) error {
	src, err := os.Open(path)
	if err != nil {
		return err
	}
	if err = verifyContent(src, before); err != nil {
		return err
	}
	return move(tmp, path, true)
}

// SyncParent flushes directory entries to disk.
func SyncParent(path string) error {
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
