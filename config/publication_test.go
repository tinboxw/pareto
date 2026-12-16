package config

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func publicationFixture(t *testing.T, backend FileType) *PublicationStore {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	doc := []byte(`{"name":"factory"}`)
	if backend == Text {
		if err := os.WriteFile(path, doc, 0600); err != nil {
			t.Fatal(err)
		}
	} else {
		path = filepath.Join(filepath.Dir(path), "config.db")
		writeTestDB(t, path, doc)
	}
	s, err := OpenPublicationStore(path, backend)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func writeTestDB(t *testing.T, path string, doc []byte) {
	t.Helper()
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("global"))
		if err != nil {
			return err
		}
		if err = b.Put([]byte("marker"), []byte("untouched")); err != nil {
			return err
		}
		return b.Put([]byte("config"), doc)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
}

func readPublication(t *testing.T, s *PublicationStore) PublicationSnapshot {
	t.Helper()
	view, err := s.Read()
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func TestPublicationLoadBootDocument(t *testing.T) {
	s := publicationFixture(t, Text)
	boot, err := s.BeginBoot()
	if err != nil {
		t.Fatal(err)
	}
	overwriteLocalDocument(t, s, []byte(`{"name":"changed"}`))
	cfg := New()
	cfg.SetDefault("service.enabled", true)
	if err = cfg.LoadJSON(boot.Document); err != nil || cfg.String("name") != "factory" || !cfg.Bool("service.enabled") {
		t.Fatalf("did not merge boot snapshot with defaults: %v", err)
	}
	if err = cfg.LoadJSON([]byte("{")); err == nil || cfg.String("name") != "factory" {
		t.Fatal("invalid JSON changed the loaded configuration")
	}
}

func TestPublicationRestartRecovery(t *testing.T) {
	for _, backend := range []FileType{Text, Boltdb} {
		t.Run(backend, func(t *testing.T) {
			s := publicationFixture(t, backend)
			initial, err := s.BeginBoot()
			if err != nil {
				t.Fatal(err)
			}
			if initial.Generation != 0 || initial.Pending != nil {
				t.Fatal("unexpected initial publication")
			}
			if backend == Text {
				if _, err := os.Stat(s.path + ".publication.db"); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("ordinary read created publication ledger")
				}
			}
			p1 := Publication{PublicationSeq: 1, Revision: 7, ConfigDigest: "one"}
			one := []byte(`{"name":"valid"}`)
			if err = s.Commit(initial, p1, one, nil); err != nil {
				t.Fatal(err)
			}
			if err = s.Commit(initial, p1, one, nil); !errors.Is(err, ErrPublicationConflict) {
				t.Fatalf("stale snapshot: %v", err)
			}
			p2 := Publication{PublicationSeq: 2, Revision: 1, ConfigDigest: "two"}
			two := []byte(`{"name":"candidate"}`)
			// The running document remains the rollback point even after a manual edit.
			drift := []byte(`{"name":"manual edit"}`)
			overwriteLocalDocument(t, s, drift)
			base := readPublication(t, s)
			if !bytes.Equal(base.Document, drift) {
				t.Fatal("missing local edit")
			}
			if err = s.Commit(base, p2, two, one); err != nil {
				t.Fatal(err)
			}
			prepared := readPublication(t, s)
			if prepared.Pending == nil || *prepared.Pending != p2 || prepared.Active != p1 || prepared.Trying || !bytes.Equal(prepared.Document, two) {
				t.Fatal("wrong staged state")
			}
			boot, err := s.BeginBoot()
			if err != nil || !boot.Trying || !bytes.Equal(boot.LastGood, one) {
				t.Fatalf("candidate boot: %v", err)
			}
			// An interrupted trial must restore the previous document and remember the failed sequence.
			s, err = OpenPublicationStore(s.path, backend)
			if err != nil {
				t.Fatal(err)
			}
			restored, err := s.BeginBoot()
			if err != nil {
				t.Fatal(err)
			}
			if restored.Pending != nil || restored.Trying || restored.Failed == nil || *restored.Failed != p2 || restored.Active != p1 || !bytes.Equal(restored.Document, one) {
				t.Fatal("did not restore last-good configuration")
			}
			if err = s.Commit(restored, p2, two, one); !errors.Is(err, ErrPublicationConflict) {
				t.Fatalf("replayed failed candidate: %v", err)
			}
			p3 := p2
			p3.PublicationSeq++
			if err = s.Commit(restored, p3, two, one); err != nil {
				t.Fatal(err)
			}
			boot, err = s.BeginBoot()
			if err != nil {
				t.Fatal(err)
			}
			if err = s.FinishBoot(boot, true); err != nil {
				t.Fatal(err)
			}
			active, err := s.BeginBoot()
			if err != nil || active.Pending != nil || active.LastGood != nil || active.Active != p3 || !bytes.Equal(active.Document, two) {
				t.Fatalf("lost confirmed boot: %v", err)
			}
			if backend == Boltdb {
				db, err := bolt.Open(s.path, 0600, &bolt.Options{ReadOnly: true})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				err = db.View(func(tx *bolt.Tx) error {
					g := tx.Bucket([]byte("global"))
					if string(g.Get([]byte("marker"))) != "untouched" || !bytes.Equal(g.Get([]byte("config")), two) {
						t.Error("overwrote unrelated data or failed to update global/config")
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestPublicationConcurrentCAS(t *testing.T) {
	for _, backend := range []FileType{Text, Boltdb} {
		t.Run(backend, func(t *testing.T) {
			s := publicationFixture(t, backend)
			base := readPublication(t, s)
			results := make(chan error, 2)
			for i := uint64(1); i <= 2; i++ {
				go func(seq uint64) {
					results <- s.Commit(base, Publication{PublicationSeq: seq, ConfigDigest: "same"}, base.Document, nil)
				}(i)
			}
			err1, err2 := <-results, <-results
			if err1 != nil && !errors.Is(err1, ErrPublicationConflict) || err2 != nil && !errors.Is(err2, ErrPublicationConflict) || (err1 == nil) == (err2 == nil) {
				t.Fatalf("expected one commit and one conflict: %v / %v", err1, err2)
			}
		})
	}
}

func TestPublicationNormalBootWithSharedReader(t *testing.T) {
	for _, backend := range []FileType{Text, Boltdb} {
		t.Run(backend, func(t *testing.T) {
			s := publicationFixture(t, backend)
			base := readPublication(t, s)
			p := Publication{PublicationSeq: 9, ConfigDigest: "local"}
			if err := s.Commit(base, p, base.Document, nil); err != nil {
				t.Fatal(err)
			}
			path := s.path
			if backend == Text {
				path += ".publication.db"
			}
			reader, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			if boot, err := s.BeginBoot(); err != nil || boot.Active != p || boot.Pending != nil {
				t.Fatalf("read-only boot: %v", err)
			}
			if got := readPublication(t, s); got.Active != p {
				t.Fatal("lost active publication")
			}
			cfg := New()
			if err := cfg.Load(s.path, backend, Json); err != nil || cfg.String("name") != "factory" {
				t.Fatalf("ordinary configuration load: %v", err)
			}
		})
	}
}

func overwriteLocalDocument(t *testing.T, s *PublicationStore, doc []byte) {
	t.Helper()
	if s.backend == Text {
		if err := os.WriteFile(s.path, doc, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	db, err := bolt.Open(s.path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("global")).Put([]byte("config"), doc) }); err != nil {
		t.Fatal(err)
	}
}

func TestPublicationRecoversTextIntent(t *testing.T) {
	for _, phase := range []string{"before rename", "after rename", "external edit"} {
		t.Run(phase, func(t *testing.T) {
			s := publicationFixture(t, Text)
			first := readPublication(t, s)
			if err := makePublicationLedger(s.path+".publication.db", s.path); err != nil {
				t.Fatal(err)
			}
			goal := []byte(`{"name":"next"}`)
			target := Publication{PublicationSeq: 9, ConfigDigest: "nine"}
			intent := fileIntent{Before: sha256.Sum256(first.Document), Document: goal, State: publicationState{Generation: 1, Active: target}}
			db, err := bolt.Open(s.path+".publication.db", 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err = writeIntent(db, intent); err != nil {
				t.Fatal(err)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			if phase == "after rename" {
				if err = os.WriteFile(s.path, goal, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if phase == "external edit" {
				if err = os.WriteFile(s.path, []byte(`{"name":"local"}`), 0600); err != nil {
					t.Fatal(err)
				}
				if _, err = s.Read(); !errors.Is(err, ErrPublicationConflict) {
					t.Fatalf("expected conflict: %v", err)
				}
				if string(readPublication(t, s).Document) != `{"name":"local"}` {
					t.Fatal("lost concurrent edit")
				}
				return
			}
			got := readPublication(t, s)
			if !bytes.Equal(got.Document, goal) || got.Active != target || got.Generation != 1 {
				t.Fatal("did not finish interrupted replacement")
			}
		})
	}
}
