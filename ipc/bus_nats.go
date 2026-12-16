package ipc

import (
	"context"
	"errors"
	"sync"

	"github.com/nats-io/nats.go"
)

// NatsBus delivers events over a NATS connection.
type NatsBus struct{ *nats.Conn }

// NewNatsBus opens a bus with reconnect buffering disabled.
func NewNatsBus(conf *BusConf) (Bus, error) {
	name := conf.Name
	if name == "" {
		name = "nats-based bus"
	}
	nc, err := connectNATS(conf.Broker, name, nats.ReconnectBufSize(-1))
	if err != nil {
		return nil, err
	}
	return &NatsBus{Conn: nc}, nil
}

// Subscribe registers a handler and returns its cancellation function.
func (n *NatsBus) Subscribe(topic string, fn Handler) (Unsubscribe, error) {
	return n.subscribe(topic, fn, false)
}

// SubscribeOnce registers a handler for a single message.
func (n *NatsBus) SubscribeOnce(topic string, fn Handler) (Unsubscribe, error) {
	return n.subscribe(topic, fn, true)
}

func (n *NatsBus) subscribe(topic string, fn Handler, once bool) (Unsubscribe, error) {
	if fn == nil {
		return nil, errors.New("missing subscription handler")
	}
	return subscribeNATS(n.Conn, topic, func(m *nats.Msg) {
		// Delivery can precede Subscribe returning. Use the subscription attached to the message.
		if once {
			_ = m.Sub.Unsubscribe()
		}
		fn(m.Data)
	})
}

func subscribeNATS(nc *nats.Conn, subject string, handler nats.MsgHandler) (Unsubscribe, error) {
	ctx, cancel := context.WithTimeout(context.Background(), nc.Opts.Timeout)
	defer cancel()
	return SubscribeNATS(ctx, nc, []string{subject}, handler)
}

// SubscribeNATS confirms a batch on one connection and cancels the entire batch on failure.
// The context must have a deadline for the server round trip.
func SubscribeNATS(ctx context.Context, nc *nats.Conn, subjects []string, handler nats.MsgHandler) (Unsubscribe, error) {
	if len(subjects) == 0 || handler == nil {
		return nil, errors.New("missing NATS subjects or handler")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if nc == nil || !nc.IsConnected() {
		return nil, nats.ErrConnectionClosed
	}
	before, reconnects := nc.LastError(), nc.Stats().Reconnects
	subs := make([]*nats.Subscription, 0, len(subjects))
	stop := sync.OnceValue(func() error {
		var result error
		for _, sub := range subs {
			if err := sub.Unsubscribe(); err != nil && !errors.Is(err, nats.ErrBadSubscription) && !errors.Is(err, nats.ErrConnectionClosed) {
				result = errors.Join(result, err)
			}
		}
		return result
	})
	for _, subject := range subjects {
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, stop())
		}
		sub, err := nc.Subscribe(subject, handler)
		if err != nil {
			return nil, errors.Join(err, stop())
		}
		subs = append(subs, sub)
	}
	if err := confirmSubscriptions(ctx, nc, before, reconnects); err != nil {
		return nil, errors.Join(err, stop())
	}
	return stop, nil
}

// A successful local Subscribe can still be rejected before the server's PONG.
func confirmSubscriptions(ctx context.Context, nc *nats.Conn, before error, reconnects uint64) error {
	if err := nc.FlushWithContext(ctx); err != nil {
		return err
	}
	if last := nc.LastError(); last != nil && last != before {
		return last
	}
	if !nc.IsConnected() || nc.Stats().Reconnects != reconnects {
		return nats.ErrConnectionClosed
	}
	return nil
}
