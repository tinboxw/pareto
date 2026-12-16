package transport

import (
	"context"
	"crypto/tls"
	"net"
	"net/url"
	"time"
)

func (c *MQTT) connect(ctx context.Context, broker *url.URL, config *tls.Config, id string, onError func(error)) (*mqttSession, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dial := (&net.Dialer{}).DialContext
	if config != nil {
		dial = (&tls.Dialer{Config: config}).DialContext
	}
	conn, err := dial(ctx, "tcp", broker.Host)
	if err != nil {
		return nil, err
	}
	session := new(mqttSession)
	receive := func(m Message) { c.enqueue(session, m) }
	err = session.connect(ctx, conn, broker, id, receive, func(err error) {
		if c.ctx.Err() == nil {
			go report(onError, err)
		}
	})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return session, nil
}

// Start a fresh session on reconnect and restore only registered subscriptions.
func (c *MQTT) maintain(client *mqttSession, dial func(context.Context) (*mqttSession, error), onError func(error)) {
	defer close(c.stopped)
	for {
		select {
		case <-c.ctx.Done():
			c.online.Store(nil)
			client.Close()
			return
		case <-client.Done():
			c.online.Store(nil)
		}
		var err error
		for delay := 250 * time.Millisecond; ; delay = min(delay*2, 8*time.Second) {
			select {
			case <-c.ctx.Done():
				return
			case <-time.After(delay):
			}
			client, err = dial(c.ctx)
			if err == nil {
				break
			}
			if c.ctx.Err() == nil {
				go report(onError, err)
			}
		}
		c.restore(client, onError)
	}
}

// A SUBACK can reject some filters. Keep publishing disabled while retrying on the same session.
func (c *MQTT) restore(client *mqttSession, onError func(error)) {
	for delay := 250 * time.Millisecond; ; delay = min(delay*2, 8*time.Second) {
		if err := c.restoreOnce(client); err == nil {
			return
		} else if c.ctx.Err() == nil {
			go report(onError, err)
		}
		select {
		case <-c.ctx.Done():
			return
		case <-client.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (c *MQTT) restoreOnce(client *mqttSession) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.subs) > 0 {
		topics := make(map[string]byte, len(c.subs))
		for address, sub := range c.subs {
			topics[address] = sub.qos
		}
		if err := subscribeMQTT(c.ctx, client, topics); err != nil {
			return err
		}
	}
	select {
	case <-client.Done():
		return nil
	case <-c.ctx.Done():
		return nil
	default:
	}
	c.online.Store(client)
	for ch := range c.readyObservers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return nil
}
