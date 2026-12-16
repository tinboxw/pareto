package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
)

type mqttSession struct{ *paho.Client }

// Paho serializes packet writes. Bound each write on a stalled connection.
type mqttConn struct{ net.Conn }

// Write bounds the next socket write.
func (c mqttConn) Write(data []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(data)
}

func (c *mqttSession) connect(ctx context.Context, conn net.Conn, broker *url.URL, id string, receive func(Message), onError func(error)) error {
	client := paho.NewClient(paho.ClientConfig{
		Conn: packets.NewThreadSafeConn(mqttConn{conn}), PacketTimeout: timeout,
		OnClientError: onError,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(in paho.PublishReceived) (bool, error) {
			p := in.Packet
			packet := Message{Address: p.Topic, Data: p.Payload, Retained: p.Retain}
			if p.Properties != nil {
				packet.ResponseTopic = p.Properties.ResponseTopic
				packet.CorrelationData = p.Properties.CorrelationData
				if expiry := p.Properties.MessageExpiry; expiry != nil {
					packet.ExpiresAtMS = time.Now().UnixMilli() + int64(*expiry)*1000
				}
			}
			receive(packet)
			return true, nil
		}},
	})
	cp := &paho.Connect{ClientID: id, KeepAlive: 30, CleanStart: true}
	if u := broker.User; u != nil {
		cp.UsernameFlag, cp.Username = true, u.Username()
		pw, ok := u.Password()
		cp.PasswordFlag, cp.Password = ok, []byte(pw)
	}
	if _, err := client.Connect(ctx, cp); err != nil {
		return err
	}
	c.Client = client
	return nil
}

// Close disconnects the current client.
func (c mqttSession) Close() { _ = c.Disconnect(&paho.Disconnect{}) }

// Publish maps the response, correlation and expiry properties to an MQTT 5 packet.
func (c mqttSession) Publish(ctx context.Context, message Publication) error {
	packet := &paho.Publish{Topic: message.Address, Payload: message.Data, QoS: message.MQTTQoS}
	if message.ResponseTopic != "" || len(message.CorrelationData) != 0 || message.ExpiresAtMS != 0 {
		packet.Properties = &paho.PublishProperties{ResponseTopic: message.ResponseTopic, CorrelationData: message.CorrelationData}
	}
	// Round up to whole seconds. The application checks the finer message deadline.
	if end := message.ExpiresAtMS; end != 0 {
		now := time.Now().UnixMilli()
		if end <= now {
			return context.DeadlineExceeded
		}
		sec := uint32(min((end-now+999)/1000, int64(1<<32-1)))
		packet.Properties.MessageExpiry = &sec
	}
	_, err := c.Client.Publish(ctx, packet)
	return err
}

// Unsubscribe removes the given broker filters.
func (c mqttSession) Unsubscribe(ctx context.Context, addresses []string) error {
	_, err := c.Client.Unsubscribe(ctx, &paho.Unsubscribe{Topics: addresses})
	return err
}

// Subscribe requires an acknowledgement at the requested QoS for each filter.
func (c mqttSession) Subscribe(ctx context.Context, topics map[string]byte) error {
	req := &paho.Subscribe{Subscriptions: make([]paho.SubscribeOptions, 0, len(topics))}
	for address, qos := range topics {
		req.Subscriptions = append(req.Subscriptions, paho.SubscribeOptions{Topic: address, QoS: qos, RetainHandling: 2, RetainAsPublished: true})
	}
	ack, err := c.Client.Subscribe(ctx, req)
	if err != nil {
		return fmt.Errorf("wait for MQTT SUBACK: %w", err)
	}
	if ack == nil || len(ack.Reasons) != len(req.Subscriptions) {
		return errors.New("invalid MQTT SUBACK")
	}
	for i, sub := range req.Subscriptions {
		if ack.Reasons[i] != sub.QoS {
			return fmt.Errorf("MQTT subscription or QoS denied for %s", sub.Topic)
		}
	}
	return nil
}
