package ipc

import (
	"context"
	"errors"
)

// CalleeHandler processes a request and returns a reply or an error.
type CalleeHandler = func([]byte) ([]byte, error)

// RPC exposes handlers and calls methods with caller-supplied deadlines.
type RPC interface {
	// Expose serves a method for the lifetime of the connection.
	Expose(name string, handler CalleeHandler) error
	// Bind returns a cancellation function for this registration only.
	Bind(name string, handler CalleeHandler) (Unsubscribe, error)
	Call(ctx context.Context, name string, data []byte) ([]byte, error)
	Close()
}

// RpcType selects the request transport.
type RpcType int

// RPC transports.
const (
	InterProcRpc RpcType = iota + 1
	InnerProcRpc
)

// RPCConf names the client and its optional NATS broker.
type RPCConf struct {
	Name   string
	Type   RpcType
	Broker string
}

// NewRPC creates a request endpoint. A nil configuration selects local calls.
func NewRPC(conf *RPCConf) (RPC, error) {
	if conf == nil || conf.Type == InnerProcRpc {
		return NewInProcRPC(), nil
	}
	if conf.Type != InterProcRpc || conf.Broker == "" {
		return nil, errors.New("invalid RPC configuration")
	}
	return NewNatsRPC(conf)
}
