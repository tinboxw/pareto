package ipc

import (
	"bytes"
	"errors"
	"sync"
)

// EventBus routes events within this instance.
type EventBus struct {
	mu       sync.Mutex
	handlers map[string]map[*eventHandler]struct{}
}

type eventHandler struct {
	fn   Handler
	once bool
}

// NewEventBus creates an empty local subscription registry.
func NewEventBus(_ *BusConf) (Bus, error) {
	return &EventBus{handlers: make(map[string]map[*eventHandler]struct{})}, nil
}

// Close removes all handlers and rejects subsequent publications.
func (bus *EventBus) Close() {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	bus.handlers = nil
}

// IsClosed reports whether the bus has been closed.
func (bus *EventBus) IsClosed() bool {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	return bus.handlers == nil
}

// Subscribe registers a handler and returns its cancellation function.
func (bus *EventBus) Subscribe(topic string, fn Handler) (Unsubscribe, error) {
	return bus.subscribe(topic, fn, false)
}

// SubscribeOnce registers a handler for a single message.
func (bus *EventBus) SubscribeOnce(topic string, fn Handler) (Unsubscribe, error) {
	return bus.subscribe(topic, fn, true)
}

func (bus *EventBus) subscribe(topic string, fn Handler, once bool) (Unsubscribe, error) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.handlers == nil || topic == "" || fn == nil {
		return nil, errors.New("invalid subscription or closed bus")
	}
	h := &eventHandler{fn, once}
	if bus.handlers[topic] == nil {
		bus.handlers[topic] = make(map[*eventHandler]struct{})
	}
	bus.handlers[topic][h] = struct{}{}
	return func() error {
		bus.mu.Lock()
		defer bus.mu.Unlock()
		delete(bus.handlers[topic], h)
		if len(bus.handlers[topic]) == 0 {
			delete(bus.handlers, topic)
		}
		return nil
	}, nil
}

// Publish schedules each handler with a private copy of data.
func (bus *EventBus) Publish(topic string, data []byte) error {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.handlers == nil {
		return errors.New("closed bus")
	}
	for h := range bus.handlers[topic] {
		if h.once {
			delete(bus.handlers[topic], h)
		}
		go h.fn(bytes.Clone(data))
	}
	if len(bus.handlers[topic]) == 0 {
		delete(bus.handlers, topic)
	}
	return nil
}
