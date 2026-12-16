package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/zourva/pareto/box/file"
	bolt "go.etcd.io/bbolt"
)

var publicationBucket = []byte("pareto.config.publication.v1")
var stateKey = []byte("state")
var intentKey = []byte("intent")
var errRecoveryRequired = errors.New("pending configuration file write")

type publicationEdit func(*publicationState, []byte) (document []byte, changed bool, err error)

// For text sources, persist the old digest and target before replacing the file and committing state.
// Recovery replays the intent only if it would not overwrite a subsequent manual edit.
type fileIntent struct {
	Before   [sha256.Size]byte `json:"before"`
	Document []byte            `json:"document"`
	State    publicationState  `json:"state"`
}

func (s *PublicationStore) ledgerPath(create bool) (string, error) {
	if s.backend == Boltdb {
		return s.path, nil
	}
	path := s.path + ".publication.db"
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if !create {
			return "", nil // An initial read needs no writable directory.
		}
		if err = makePublicationLedger(path, s.path); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return "", errors.New("invalid configuration publication ledger")
	}
	// A ledger with weaker permissions must never receive new credentials.
	return path, file.CheckPermissions(s.path, path)
}

// Publish the fully initialized ledger without overwriting a concurrent creator.
func makePublicationLedger(path, source string) error {
	return file.CreateAtomic(path, source, func(tmp string) error {
		db, err := openConfigDB(tmp, false, 2*time.Second)
		if err != nil {
			return err
		}
		err = savePublication(db, publicationState{}, nil, false)
		return errors.Join(err, db.Close())
	})
}

func (s *PublicationStore) change(create bool, edit publicationEdit) (PublicationSnapshot, error) {
	var empty PublicationSnapshot
	path, err := s.ledgerPath(create)
	if err != nil {
		return empty, err
	}
	if path == "" {
		doc, err := os.ReadFile(s.path)
		return publicationState{}.snapshot(doc), err
	}
	if !create {
		snap, writable, err := s.inspect(path, edit)
		if err != nil || !writable {
			return snap, err
		}
	}
	db, err := openConfigDB(path, false, 2*time.Second)
	if err != nil {
		return empty, err
	}
	defer db.Close()
	if s.backend == Text {
		if err = s.recoverFile(db, false); err != nil {
			return empty, err
		}
	}
	return s.changeLocked(db, edit)
}

func (s *PublicationStore) changeLocked(db *bolt.DB, edit publicationEdit) (PublicationSnapshot, error) {
	var empty PublicationSnapshot
	st, doc, err := s.load(db)
	if err != nil {
		return empty, err
	}
	if edit == nil {
		return st.snapshot(doc), nil
	}
	next, changed, err := edit(&st, doc)
	if err != nil {
		return empty, err
	}
	if !changed {
		return st.snapshot(doc), nil
	}
	st.Generation++
	if s.backend == Text && !bytes.Equal(next, doc) {
		intent := fileIntent{Before: sha256.Sum256(doc), Document: next, State: st}
		if err = writeIntent(db, intent); err == nil {
			err = s.recoverFile(db, true)
		}
	} else {
		err = savePublication(db, st, next, s.backend == Boltdb && !bytes.Equal(next, doc))
	}
	if err != nil {
		return empty, err
	}
	return st.snapshot(next), nil
}

func openConfigDB(path string, readOnly bool, timeout time.Duration) (*bolt.DB, error) {
	return bolt.Open(path, 0600, &bolt.Options{ReadOnly: readOnly, Timeout: timeout, OpenFile: func(path string, flag int, mode os.FileMode) (*os.File, error) {
		return os.OpenFile(path, flag&^os.O_CREATE, mode)
	}})
}

// Use a shared lock for reads. Recheck under the write lock before recovery or mutation.
func (s *PublicationStore) inspect(path string, edit publicationEdit) (PublicationSnapshot, bool, error) {
	var empty PublicationSnapshot
	db, err := openConfigDB(path, true, 2*time.Second)
	if err != nil {
		return empty, false, err
	}
	defer db.Close()
	st, doc, err := s.load(db)
	if errors.Is(err, errRecoveryRequired) {
		return empty, true, nil
	}
	if err != nil || edit == nil {
		return st.snapshot(doc), false, err
	}
	_, changed, err := edit(&st, doc)
	return st.snapshot(doc), changed, err
}

func (s *PublicationStore) load(db *bolt.DB) (st publicationState, doc []byte, err error) {
	err = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(publicationBucket)
		if s.backend == Text {
			if b == nil || b.Get(stateKey) == nil {
				return errors.New("unrecognized configuration publication ledger")
			}
			if b.Get(intentKey) != nil {
				return errRecoveryRequired
			}
		}
		if b != nil {
			if raw := b.Get(stateKey); raw != nil {
				if err := json.Unmarshal(raw, &st); err != nil {
					return err
				}
				if (st.Pending != nil) != (len(st.LastGood) != 0) || (st.Trying && st.Pending == nil) {
					return errors.New("invalid publication recovery state")
				}
			}
		}
		if s.backend == Boltdb {
			doc, err = globalConfigDocument(tx)
			return err
		}
		return nil
	})
	if err == nil && s.backend == Text {
		doc, err = os.ReadFile(s.path)
	}
	return
}

func writeIntent(db *bolt.DB, in fileIntent) error {
	data, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return mutatePublication(db, func(tx *bolt.Tx, b *bolt.Bucket) error { return b.Put(intentKey, data) })
}

func (s *PublicationStore) recoverFile(db *bolt.DB, submitting bool) error {
	var in *fileIntent
	err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(publicationBucket)
		if b == nil || b.Get(stateKey) == nil {
			return errors.New("unrecognized configuration publication ledger")
		}
		if b.Get(intentKey) == nil {
			return nil
		}
		return json.Unmarshal(b.Get(intentKey), &in)
	})
	if err != nil || in == nil {
		return err
	}
	current, err := os.ReadFile(s.path)
	if err != nil {
		return uncertain(err)
	}
	if !bytes.Equal(current, in.Document) {
		if sha256.Sum256(current) != in.Before {
			return discardPublicationIntent(db, ErrPublicationConflict)
		}
		if err = file.ReplaceIfUnchanged(s.path, in.Before, in.Document); err != nil {
			if errors.Is(err, file.ErrChanged) {
				err = ErrPublicationConflict
			}
			// Discard the intent only if the original file is intact so read-only boots can proceed.
			after, e := os.ReadFile(s.path)
			switch {
			case e != nil:
				return uncertain(err)
			case bytes.Equal(after, in.Document):
				// Sync the replacement before confirming the new state.
			case sha256.Sum256(after) != in.Before:
				return discardPublicationIntent(db, ErrPublicationConflict)
			default:
				if !submitting {
					err = nil
				}
				return discardPublicationIntent(db, err)
			}
		}
	}
	if err = file.SyncParent(s.path); err != nil {
		return uncertain(err)
	}
	err = savePublication(db, in.State, nil, false)
	if err != nil {
		return uncertain(err)
	}
	return nil
}

func discardPublicationIntent(db *bolt.DB, result error) error {
	if err := mutatePublication(db, func(_ *bolt.Tx, b *bolt.Bucket) error { return b.Delete(intentKey) }); err != nil {
		return uncertain(err)
	}
	return result
}

func savePublication(db *bolt.DB, st publicationState, doc []byte, replace bool) error {
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return mutatePublication(db, func(tx *bolt.Tx, b *bolt.Bucket) error {
		if replace {
			g := tx.Bucket([]byte("global"))
			if g == nil {
				return errors.New("missing global config bucket")
			}
			if err := g.Put([]byte("config"), doc); err != nil {
				return err
			}
		}
		if err := b.Put(stateKey, data); err != nil {
			return err
		}
		return b.Delete(intentKey)
	})
}

func mutatePublication(db *bolt.DB, edit func(*bolt.Tx, *bolt.Bucket) error) error {
	tx, err := db.Begin(true)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	b, err := tx.CreateBucketIfNotExists(publicationBucket)
	if err != nil {
		return err
	}
	if err = edit(tx, b); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return uncertain(err)
	}
	return nil
}

func uncertain(err error) error { return fmt.Errorf("%w: %v", ErrPublicationUncertain, err) }
