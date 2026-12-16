package config

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/zourva/pareto/box/file"
	bolt "go.etcd.io/bbolt"
	"golang.org/x/sys/windows"
)

func TestPublicationPreservesWindowsPermissions(t *testing.T) {
	for _, mode := range []string{"inherited", "protected"} {
		t.Run(mode, func(t *testing.T) {
			s := publicationFixture(t, Text)
			if mode == "protected" {
				user, err := windows.GetCurrentProcessToken().GetTokenUser()
				if err != nil {
					t.Fatal(err)
				}
				sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
				if err != nil {
					t.Fatal(err)
				}
				acl, _, err := sd.DACL()
				if err != nil {
					t.Fatal(err)
				}
				if err = windows.SetNamedSecurityInfo(s.path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil); err != nil {
					t.Fatal(err)
				}
			}
			security := func(path string) string {
				t.Helper()
				sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.GROUP_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
				if err != nil {
					t.Fatal(err)
				}
				if err = sd.SetControl(windows.SE_DACL_AUTO_INHERITED, 0); err != nil {
					t.Fatal(err)
				}
				return sd.String()
			}
			expected := security(s.path)
			err := file.CreateAtomic(s.path+".copy", s.path, func(tmp string) error {
				if security(tmp) != expected {
					return errors.New("unsafe temporary snapshot permissions")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			base := readPublication(t, s)
			if err = s.Commit(base, Publication{PublicationSeq: 1, ConfigDigest: "updated"}, []byte(`{"new":true}`), base.Document); err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{s.path, s.path + ".publication.db"} {
				if security(path) != expected {
					t.Fatal("source DACL, owner or group changed")
				}
			}
		})
	}
}

func TestPublicationWindowsReadOnlyTarget(t *testing.T) {
	s := publicationFixture(t, Text)
	base := readPublication(t, s)
	candidate := []byte(`{"p":2}`)
	if err := os.Chmod(s.path, 0400); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(s.path, 0600)
	if err := s.Commit(base, Publication{PublicationSeq: 1, ConfigDigest: "candidate"}, candidate, base.Document); !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		t.Fatalf("replaced read-only target: %v", err)
	}
	checkBoot := func() {
		t.Helper()
		boot, err := s.BeginBoot()
		if err != nil || !bytes.Equal(boot.Document, base.Document) || boot.Generation != base.Generation || boot.Pending != nil {
			t.Fatalf("read-only configuration failed to boot: %v", err)
		}
	}
	checkBoot()
	// Simulate a crash after recording intent. A read-only source must still boot.
	db, err := bolt.Open(s.path+".publication.db", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = writeIntent(db, fileIntent{Before: sha256.Sum256(base.Document), Document: candidate})
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	checkBoot()
	checkBoot()
}
