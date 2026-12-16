package transport

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/zourva/pareto/ipc"
)

const timeout = 3 * time.Second
const natsForbidden = "> \t\r\n\x00"

// NATS wraps an owned or borrowed NATS connection.
type NATS struct {
	conn  *nats.Conn
	owned bool
}

// OpenNATS borrows conn when provided, or connects to address. Only an owned
// connection is closed by Close.
func OpenNATS(address string, conn *nats.Conn, onError func(error)) (*NATS, error) {
	if conn != nil {
		if address != "" {
			return nil, errors.New("choose a NATS URL or an existing connection")
		}
		return &NATS{conn: conn}, nil
	}
	config, err := ipc.ParseNATSURL(address)
	if err != nil {
		return nil, err
	}
	for _, endpoint := range strings.Split(config.Address, ",") {
		uri, err := url.Parse(strings.TrimSpace(endpoint))
		if err != nil || uri.Hostname() == "" || (uri.Scheme != "nats" && uri.Scheme != "tls") {
			return nil, errors.New("NATS addresses must use nats:// or tls://")
		}
	}
	conn, err = config.Connect(nats.ReconnectBufSize(-1),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { report(onError, err) }))
	if err != nil {
		return nil, err
	}
	return &NATS{conn: conn, owned: true}, nil
}

// Close closes only a connection opened by this port.
func (c *NATS) Close() {
	if c.owned {
		c.conn.Close()
	}
}

// Publish sends data only while connected.
func (c *NATS) Publish(ctx context.Context, message Publication) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.conn.IsConnected() {
		return nats.ErrConnectionClosed
	}
	return c.conn.Publish(message.Address, message.Data)
}

// Request issues one request using the caller deadline.
func (c *NATS) Request(ctx context.Context, address string, data []byte) ([]byte, error) {
	return ipc.RequestNATS(ctx, c.conn, address, data)
}

// Subscribe flushes the batch before returning and rolls back partial subscriptions on error.
func (c *NATS) Subscribe(ctx context.Context, addresses map[string]byte, handler func(Message)) (Unsubscribe, error) {
	if err := validate(addresses, natsForbidden, handler); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	subjects := make([]string, 0, len(addresses))
	for address := range addresses {
		subjects = append(subjects, address)
	}
	stop, err := ipc.SubscribeNATS(ctx, c.conn, subjects, func(msg *nats.Msg) {
		m := Message{Address: msg.Subject, Data: msg.Data}
		if msg.Reply != "" {
			m.Respond = msg.Respond
		}
		handler(m)
	})
	if err != nil {
		return nil, err
	}
	return func(context.Context) error { return stop() }, nil
}
