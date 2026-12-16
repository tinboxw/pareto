package config

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPublicationPreservesLinuxPermissions(t *testing.T) {
	s := publicationFixture(t, Text)
	// Grant nobody read-only access through a Linux POSIX ACL xattr.
	var acl bytes.Buffer
	if err := binary.Write(&acl, binary.LittleEndian, uint32(2)); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct {
		Tag, Perm uint16
		ID        uint32
	}{
		{1, 6, ^uint32(0)}, {2, 4, 65534}, {4, 0, ^uint32(0)}, {16, 4, ^uint32(0)}, {32, 0, ^uint32(0)},
	} {
		if err := binary.Write(&acl, binary.LittleEndian, entry); err != nil {
			t.Fatal(err)
		}
	}
	const attr = "system.posix_acl_access"
	if err := unix.Setxattr(s.path, attr, acl.Bytes(), 0); errors.Is(err, unix.ENOTSUP) {
		t.Skip("filesystem has no POSIX ACLs")
	} else if err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(s.path)
	if err != nil {
		t.Fatal(err)
	}
	base := readPublication(t, s)
	if err = s.Commit(base, Publication{PublicationSeq: 1, ConfigDigest: "updated"}, []byte(`{"new":true}`), base.Document); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{s.path, s.path + ".publication.db"} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if before.Mode().Perm() != info.Mode().Perm() {
			t.Fatal("file mode changed")
		}
		var buf [256]byte
		n, err := unix.Getxattr(path, attr, buf[:])
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf[:n], acl.Bytes()) {
			t.Fatal("access ACL changed")
		}
	}
	base = readPublication(t, s)
	if err = os.Chmod(s.path, 0600); err != nil {
		t.Fatal(err)
	}
	if err = s.Commit(base, Publication{PublicationSeq: 2, ConfigDigest: "restricted"}, base.Document, nil); err == nil || errors.Is(err, ErrPublicationConflict) {
		t.Fatalf("accepted ledger with different permissions: %v", err)
	}
}
