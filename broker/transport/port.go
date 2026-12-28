// Package transport provides messaging over MQTT and NATS.
package transport

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Publication describes an outgoing payload and optional MQTT 5 properties.
type Publication struct {
	Address         string
	Data            []byte
	MQTTQoS         byte
	ResponseTopic   string
	CorrelationData []byte
	// ExpiresAtMS is a Unix millisecond deadline. Zero means no expiry.
	ExpiresAtMS int64
}

// Message contains an incoming payload and transport metadata.
type Message struct {
	// ReceivedAt records local MQTT queue entry. Other transports leave it zero.
	ReceivedAt time.Time `json:"-"`
	// Respond is local to a NATS request. Never forward the reply inbox.
	Respond         func([]byte) error
	Address         string
	Data            []byte
	Retained        bool
	ResponseTopic   string
	CorrelationData []byte
	// ExpiresAtMS is a Unix millisecond deadline. Zero means no expiry.
	ExpiresAtMS int64
}

// Unsubscribe releases the registrations made by one Subscribe call.
type Unsubscribe func(context.Context) error

// Port uses a map of addresses or single-level filters to MQTT QoS for batched subscriptions.
// Handlers can run concurrently and receive the actual source address.
type Port interface {
	Publish(context.Context, Publication) error
	Subscribe(context.Context, map[string]byte, func(Message)) (Unsubscribe, error)
}

func validate(addresses map[string]byte, forbidden string, handler func(Message)) error {
	if len(addresses) == 0 || handler == nil {
		return fmt.Errorf("at least one address and a handler are required")
	}
	for address, qos := range addresses {
		if address == "" || strings.ContainsAny(address, forbidden) || qos > 2 {
			return fmt.Errorf("invalid address or QoS: %q (%d)", address, qos)
		}
	}
	return nil
}

func onceStop(stop Unsubscribe) Unsubscribe {
	var once sync.Once
	var err error
	return func(ctx context.Context) error {
		once.Do(func() { err = stop(ctx) })
		return err
	}
}

func report(onError func(error), err error) {
	if err != nil && onError != nil {
		onError(err)
	}
}

func withCleanup(err, cleanup error) error {
	if cleanup != nil {
		return fmt.Errorf("%w (cleanup: %v)", err, cleanup)
	}
	return err
}
