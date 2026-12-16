package node

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"google.golang.org/grpc/stats"
)

type sessionKey = stats.ConnTagInfo

// gRPC creates a connection before the S1 handshake supplies a client ID.
type session struct {
	clientID string
	stream   S1Service_StreamTransferServer
}

type sessionManager struct {
	mu       sync.RWMutex
	sessions map[*sessionKey]*session
}

func newSessionManager() *sessionManager {
	return &sessionManager{sessions: make(map[*sessionKey]*session)}
}

func connectionKey(ctx context.Context) *sessionKey {
	key, _ := ctx.Value(sessionKeyID).(*sessionKey)
	return key
}

func (sm *sessionManager) save(key *sessionKey) int {
	sm.mu.Lock()
	sm.sessions[key] = &session{}
	count := len(sm.sessions)
	sm.mu.Unlock()

	nodeLog.WithField("remote", key.RemoteAddr).Info("session created")
	return count
}

func (sm *sessionManager) delete(key *sessionKey) int {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	delete(sm.sessions, key)
	return len(sm.sessions)
}

// Return the identity by value so concurrent RPCs never read an unlocked session.
func (sm *sessionManager) identity(key *sessionKey) (string, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	s, ok := sm.sessions[key]
	if !ok {
		return "", false
	}
	return s.clientID, true
}

func (sm *sessionManager) bind(key *sessionKey, id string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if s := sm.sessions[key]; s != nil {
		s.clientID = id
	}
}

func (sm *sessionManager) updateStream(stream S1Service_StreamTransferServer) error {
	key := connectionKey(stream.Context())
	if key == nil {
		return errors.New("session key is nil")
	}
	sm.mu.Lock()
	s := sm.sessions[key]
	if s == nil {
		sm.mu.Unlock()
		return fmt.Errorf("session not found for key %p", key)
	}
	s.stream = stream
	id := s.clientID
	sm.mu.Unlock()

	nodeLog.WithField("client_id", id).Info("session stream updated")
	return nil
}
