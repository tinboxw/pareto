package config

import (
	"bytes"
	"errors"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

// BoltdbProvider reads the global/config document for a Koanf parser.
type BoltdbProvider struct {
	path string
}

// NewBoltdbProvider returns a boltdb provider.
func NewBoltdbProvider(path string) *BoltdbProvider {
	return &BoltdbProvider{path: filepath.Clean(path)}
}

// ReadBytes reads the complete document in a shared read-only transaction.
func (f *BoltdbProvider) ReadBytes() ([]byte, error) {
	db, err := openConfigDB(f.path, true, 5*time.Second)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var doc []byte
	err = db.View(func(tx *bolt.Tx) error {
		doc, err = globalConfigDocument(tx)
		return err
	})
	return doc, err
}

func globalConfigDocument(tx *bolt.Tx) ([]byte, error) {
	b := tx.Bucket([]byte("global"))
	if b != nil {
		if doc := b.Get([]byte("config")); doc != nil {
			return bytes.Clone(doc), nil
		}
	}
	return nil, errors.New("missing global/config")
}

// Read is not supported by boltdb provider.
func (f *BoltdbProvider) Read() (map[string]any, error) {
	return nil, errors.New("boltdb provider does not support this method")
}
