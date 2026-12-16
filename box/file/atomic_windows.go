package file

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const fileSecurity = windows.OWNER_SECURITY_INFORMATION | windows.GROUP_SECURITY_INFORMATION | windows.DACL_SECURITY_INFORMATION

// Apply owner, group and DACL at creation and hold the exclusive handle until the write completes.
func tempLike(dir, source string) (*os.File, error) {
	sd, err := windows.GetNamedSecurityInfo(source, windows.SE_FILE_OBJECT, fileSecurity)
	if err != nil {
		return nil, err
	}
	control, _, err := sd.Control()
	if err != nil {
		return nil, err
	}
	if err = sd.SetControl(windows.SE_DACL_PROTECTED, windows.SE_DACL_PROTECTED); err != nil {
		return nil, err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, ".pareto-atomic-"+hex.EncodeToString(nonce[:]))
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	sa := windows.SecurityAttributes{SecurityDescriptor: sd}
	sa.Length = uint32(unsafe.Sizeof(sa))
	h, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE|windows.READ_CONTROL|windows.WRITE_DAC, 0, &sa, windows.CREATE_NEW, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(h), path)
	if err = confirmACL(h, sd, control); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return f, nil
}

func confirmACL(h windows.Handle, want *windows.SECURITY_DESCRIPTOR, control windows.SECURITY_DESCRIPTOR_CONTROL) error {
	if control&windows.SE_DACL_PROTECTED == 0 {
		acl, _, err := want.DACL()
		if err != nil {
			return err
		}
		if err = windows.SetSecurityInfo(h, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.UNPROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil); err != nil {
			return err
		}
		if err = want.SetControl(windows.SE_DACL_PROTECTED, 0); err != nil {
			return err
		}
	}
	got, err := windows.GetSecurityInfo(h, windows.SE_FILE_OBJECT, fileSecurity)
	if err != nil {
		return err
	}
	// Ignore the auto-inherited marker but compare protection and all ACE inheritance flags.
	return equalPermissions(want, got)
}

func equalPermissions(a, b *windows.SECURITY_DESCRIPTOR) error {
	for _, sd := range []*windows.SECURITY_DESCRIPTOR{a, b} {
		if err := sd.SetControl(windows.SE_DACL_AUTO_INHERITED, 0); err != nil {
			return err
		}
	}
	if want := a.String(); want == "" || b.String() != want {
		return errors.New("file security descriptors differ")
	}
	return nil
}

// CheckPermissions compares owner, group and access permissions.
func CheckPermissions(src, path string) error {
	a, err := windows.GetNamedSecurityInfo(src, windows.SE_FILE_OBJECT, fileSecurity)
	if err != nil {
		return err
	}
	b, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, fileSecurity)
	if err != nil {
		return err
	}
	return equalPermissions(a, b)
}

func move(src, dst string, replace bool) error {
	from, err := windows.UTF16PtrFromString(src)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(dst)
	if err != nil {
		return err
	}
	flags := uint32(windows.MOVEFILE_WRITE_THROUGH)
	if replace {
		flags |= windows.MOVEFILE_REPLACE_EXISTING
	}
	return windows.MoveFileEx(from, to, flags)
}

// NTFS may return ACCESS_DENIED while readers block replacement.
// Recheck the digest on each attempt and release the read handle before renaming.
func replace(tmp, path string, before [sha256.Size]byte) error {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		h, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
		if err == nil {
			if err = verifyContent(os.NewFile(uintptr(h), path), before); err != nil {
				return err
			}
			err = move(tmp, path, true)
			if !errors.Is(err, windows.ERROR_ACCESS_DENIED) && !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
				return err
			}
			if attr, check := windows.GetFileAttributes(name); check == nil && attr&windows.FILE_ATTRIBUTE_READONLY != 0 {
				return err
			}
		} else if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
			return err
		}
		if !time.Now().Before(deadline) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// SyncParent relies on the WRITE_THROUGH flag passed to MoveFileEx.
func SyncParent(string) error { return nil }
