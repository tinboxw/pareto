// Package ipc provides in-process and NATS event delivery and request/reply messaging.
package ipc

import "errors"

// BusType selects the event transport.
type BusType int

// Bus implementations.
const (
	InterProcBus BusType = iota + 1
	InnerProcBus
)

// BusConf names a bus and its optional NATS broker.
type BusConf struct {
	Name   string
	Type   BusType
	Broker string
}

// Handler consumes a published payload.
type Handler func([]byte)

// Unsubscribe cancels only the registration that returned it.
type Unsubscribe func() error

// Bus publishes events to independent subscriptions.
type Bus interface {
	Publish(topic string, data []byte) error
	Subscribe(topic string, fn Handler) (Unsubscribe, error)
	SubscribeOnce(topic string, fn Handler) (Unsubscribe, error)
	Close()
}

// NewBus selects the requested transport. A nil configuration creates a local bus.
func NewBus(conf *BusConf) (Bus, error) {
	if conf == nil || conf.Type == InnerProcBus {
		return NewEventBus(conf)
	}
	if conf.Type != InterProcBus || conf.Broker == "" {
		return nil, errors.New("invalid Bus configuration")
	}
	return NewNatsBus(conf)
}
