package file

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

func TestWindowsReaderDuringReplace(t *testing.T) {
	for _, name := range []string{"reader released", "edited during retry", "reader retained"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "source")
			old := []byte("before")
			if err := os.WriteFile(path, old, 0600); err != nil {
				t.Fatal(err)
			}
			target, manual := []byte(`{"p":2}`), []byte(`{"p":"field"}`)
			tmp := filepath.Join(filepath.Dir(path), "prepared.json")
			if err := os.WriteFile(tmp, target, 0600); err != nil {
				t.Fatal(err)
			}
			mode := os.O_RDONLY
			if name == "edited during retry" {
				mode = os.O_RDWR
			}
			f, err := os.OpenFile(path, mode, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			// Confirm that the open reader prevents deletion before testing the retry path.
			heldError := move(tmp, path, true)
			if !errors.Is(heldError, windows.ERROR_ACCESS_DENIED) && !errors.Is(heldError, windows.ERROR_SHARING_VIOLATION) {
				t.Fatalf("expected MoveFileEx to fail on the held target, got %v", heldError)
			}
			result := make(chan error, 1)
			go func() { result <- replace(tmp, path, sha256.Sum256(old)) }()
			if name != "reader retained" {
				select {
				case err := <-result:
					t.Fatalf("unexpected outcome while reader held: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
				if name == "edited during retry" {
					if _, err := f.WriteAt(manual, 0); err != nil {
						t.Fatal(err)
					}
					if err := f.Truncate(int64(len(manual))); err != nil {
						t.Fatal(err)
					}
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
			want, wantErr := target, error(nil)
			switch name {
			case "edited during retry":
				want, wantErr = manual, ErrChanged
			case "reader retained":
				want, wantErr = old, heldError
			}
			select {
			case err := <-result:
				if !errors.Is(err, wantErr) {
					t.Fatalf("unexpected replacement result: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("replacement did not return within its retry window")
			}
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("unexpected final document: %v", err)
			}
		})
	}
}
