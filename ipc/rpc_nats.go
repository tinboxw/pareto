package ipc

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go"
)

// NatsRPC serves and calls methods over NATS.
type NatsRPC struct{ *nats.Conn }

// Expose serves a method until the connection closes.
func (r *NatsRPC) Expose(name string, handler CalleeHandler) error {
	_, err := r.Bind(name, handler)
	return err
}

// Bind rejects expired requests and lets the owner release this subscription.
func (r *NatsRPC) Bind(name string, handler CalleeHandler) (Unsubscribe, error) {
	if handler == nil {
		return nil, errors.New("missing RPC handler")
	}
	return subscribeNATS(r.Conn, name, func(msg *nats.Msg) {
		if msg.Reply == "" {
			return
		}
		var rsp []byte
		_, err := RequestDeadline(msg)
		if err == nil {
			rsp, err = handler(msg.Data)
		}
		if err := Respond(msg, rsp, err); err != nil {
			natsLog.WithField("subject", name).WithError(err).Error("RPC reply failed")
		}
	})
}

// Call sends a single request with the caller deadline.
func (r *NatsRPC) Call(ctx context.Context, name string, data []byte) ([]byte, error) {
	return RequestNATS(ctx, r.Conn, name, data)
}

// NewNatsRPC opens an RPC connection with reconnect buffering disabled.
func NewNatsRPC(conf *RPCConf) (RPC, error) {
	name := conf.Name
	if name == "" {
		name = "nats-based rpc"
	}
	// Never replay a queued request after reconnecting.
	nc, err := connectNATS(conf.Broker, name, nats.ReconnectBufSize(-1))
	if err != nil {
		return nil, err
	}
	return &NatsRPC{Conn: nc}, nil
}
