package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// Publication identifies a release independently of the configuration document. The caller supplies the digest.
type Publication struct {
	PublicationSeq uint64 `json:"publicationSeq"`
	Revision       uint64 `json:"revision"`
	ConfigDigest   string `json:"configDigest"`
}

// PublicationSnapshot pairs a document with the publication state observed in the same read.
type PublicationSnapshot struct {
	Document        []byte
	LastGood        []byte `json:"-"` // Available only while validating a candidate at boot.
	Generation      uint64
	Active          Publication
	Pending, Failed *Publication
	Trying          bool
}

type publicationState struct {
	Generation    uint64             `json:"generation"`
	Active        Publication        `json:"active"`
	Pending       *Publication       `json:"pending,omitempty"`
	Failed        *Publication       `json:"failed,omitempty"`
	Trying        bool               `json:"trying,omitempty"`
	LastGood      []byte             `json:"lastGood,omitempty"`
	CandidateHash *[sha256.Size]byte `json:"candidateHash,omitempty"`
}

// Publication errors distinguish a stale snapshot from an uncertain commit.
var (
	ErrPublicationConflict  = errors.New("configuration or publication state changed")
	ErrPublicationUncertain = errors.New("configuration commit outcome unknown")
)

// PublicationStore binds a release to the resolved configuration path chosen at startup.
type PublicationStore struct {
	path    string
	backend FileType
}

// OpenPublicationStore opens an existing regular file as a text or BoltDB publication source.
func OpenPublicationStore(path string, backend FileType) (*PublicationStore, error) {
	if backend != Text && backend != Boltdb {
		return nil, errors.New("unsupported publication store")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	abs, err = filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("configuration source must be a regular file")
	}
	return &PublicationStore{abs, backend}, nil
}

func (st publicationState) snapshot(doc []byte) PublicationSnapshot {
	return PublicationSnapshot{Document: doc, Generation: st.Generation, Active: st.Active, Pending: st.Pending, Failed: st.Failed, Trying: st.Trying}
}

// Compare both fields to detect manual edits that did not advance the generation.
func (st publicationState) matches(previous PublicationSnapshot, doc []byte) bool {
	return previous.Generation == st.Generation && bytes.Equal(previous.Document, doc)
}

// Read returns the current document and state, recovering interrupted writes if necessary.
func (s *PublicationStore) Read() (PublicationSnapshot, error) { return s.change(false, nil) }

// Commit persists a publication. Pass nil for a live update or the running document for rollback after restart.
func (s *PublicationStore) Commit(previous PublicationSnapshot, p Publication, document, lastGood []byte) error {
	if !validPublicationDocument(document) || (lastGood != nil && !validPublicationDocument(lastGood)) || p.PublicationSeq == 0 || p.ConfigDigest == "" {
		return errors.New("invalid configuration publication")
	}
	_, err := s.change(true, func(st *publicationState, doc []byte) ([]byte, bool, error) {
		if !st.matches(previous, doc) || st.Pending != nil || p.PublicationSeq < st.Active.PublicationSeq ||
			(p.PublicationSeq == st.Active.PublicationSeq && p != st.Active) ||
			(st.Failed != nil && p.PublicationSeq <= st.Failed.PublicationSeq) {
			return nil, false, ErrPublicationConflict
		}
		if lastGood != nil {
			st.Pending = &p
			st.LastGood = lastGood
			sum := sha256.Sum256(document)
			st.CandidateHash = &sum
		} else {
			st.Active = p
		}
		return document, true, nil
	})
	return err
}

func validPublicationDocument(doc []byte) bool {
	doc = bytes.TrimSpace(doc)
	return len(doc) > 0 && doc[0] == '{' && json.Valid(doc)
}

// BeginBoot starts a trial or restores the last good document after an unconfirmed boot.
func (s *PublicationStore) BeginBoot() (PublicationSnapshot, error) {
	var lastGood []byte
	boot, err := s.change(false, func(st *publicationState, doc []byte) ([]byte, bool, error) {
		if st.Pending == nil {
			return doc, false, nil
		}
		if st.Trying || st.CandidateHash == nil || *st.CandidateHash != sha256.Sum256(doc) {
			return st.finish(doc, false), true, nil
		}
		st.Trying = true
		lastGood = st.LastGood
		return doc, true, nil
	})
	if boot.Trying {
		boot.LastGood = lastGood
	}
	return boot, err
}

// FinishBoot confirms the trial or restores the previous document and records the failed publication.
func (s *PublicationStore) FinishBoot(previous PublicationSnapshot, success bool) error {
	_, err := s.change(false, func(st *publicationState, doc []byte) ([]byte, bool, error) {
		if !st.matches(previous, doc) {
			return nil, false, ErrPublicationConflict
		}
		if st.Pending == nil {
			return doc, false, nil
		}
		if !st.Trying {
			return nil, false, ErrPublicationConflict
		}
		return st.finish(doc, success), true, nil
	})
	return err
}

func (st *publicationState) finish(doc []byte, success bool) []byte {
	if success {
		st.Active = *st.Pending
	} else {
		doc, st.Failed = st.LastGood, st.Pending
	}
	st.Pending, st.LastGood, st.CandidateHash, st.Trying = nil, nil, nil, false
	return doc
}
