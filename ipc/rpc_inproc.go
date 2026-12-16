package ipc

import (
	"bytes"
	"context"
	"errors"
	"sync"
)

// InProcRPC stores handlers per instance and calls them outside the registry lock.
type InProcRPC struct {
	mu       sync.RWMutex
	handlers map[string]CalleeHandler
}

// NewInProcRPC creates an empty local registry.
func NewInProcRPC() *InProcRPC { return &InProcRPC{handlers: make(map[string]CalleeHandler)} }

// Close disables calls and releases registered handlers.
func (r *InProcRPC) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers = nil
}

// IsClosed reports whether the endpoint has been closed.
func (r *InProcRPC) IsClosed() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.handlers == nil
}

// Expose registers a method until the endpoint closes.
func (r *InProcRPC) Expose(name string, handler CalleeHandler) error {
	_, err := r.Bind(name, handler)
	return err
}

// Bind registers a unique method. Canceling it leaves in-flight calls alone.
func (r *InProcRPC) Bind(name string, handler CalleeHandler) (Unsubscribe, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handlers == nil || name == "" || handler == nil || r.handlers[name] != nil {
		return nil, errors.New("invalid or duplicate RPC registration")
	}
	r.handlers[name] = handler
	// A second cancellation must not remove a later binding of the same name.
	return sync.OnceValue(func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.handlers, name)
		return nil
	}), nil
}

// Call invokes a local handler and observes cancellation while waiting.
func (r *InProcRPC) Call(ctx context.Context, name string, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	handler := r.handlers[name]
	closed := r.handlers == nil
	r.mu.RUnlock()
	if closed {
		return nil, &RPCError{DeliveryFailed, "disconnected", "handler"}
	}
	if handler == nil {
		return nil, &RPCError{DeliveryFailed, "no_responders", "handler"}
	}
	if ctx.Done() == nil {
		return handler(data)
	}
	// Cancellation stops the wait. Copy data because the handler may outlive the caller.
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	body := bytes.Clone(data)
	go func() {
		if ctx.Err() != nil {
			return
		}
		reply, err := handler(body)
		done <- result{reply, err}
	}()
	select {
	case res := <-done:
		return res.data, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
