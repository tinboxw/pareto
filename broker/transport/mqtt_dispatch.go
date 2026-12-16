package transport

import (
	"errors"
	"strings"
	"sync"
)

const (
	mqttQueueSize      = 128
	mqttRequestWorkers = 16
)

type mqttDelivery struct {
	session *mqttSession
	message Message
}

type mqttDispatch struct {
	events, requests, replies chan mqttDelivery
	overload                  chan struct{}
	workers                   sync.WaitGroup
}

// Keep events ordered and isolate replies so blocked requests can receive their responses.
func (c *MQTT) startDispatch(onError func(error)) {
	d := &c.dispatch
	d.events = c.listenMQTT(1)
	d.requests = c.listenMQTT(mqttRequestWorkers)
	d.replies = c.listenMQTT(1)
	d.overload = make(chan struct{}, 1)
	go func() {
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-d.overload:
				report(onError, ErrMQTTOverloaded)
			}
		}
	}()
}

func (c *MQTT) listenMQTT(n int) chan mqttDelivery {
	queue := make(chan mqttDelivery, mqttQueueSize)
	c.dispatch.workers.Add(n)
	for range n {
		go func() {
			defer c.dispatch.workers.Done()
			for {
				select {
				case <-c.ctx.Done():
					return
				case item := <-queue:
					c.deliver(item)
				}
			}
		}()
	}
	return queue
}

// ErrMQTTOverloaded signals that a full dispatch queue dropped a message.
var ErrMQTTOverloaded = errors.New("MQTT receive queue full, message dropped")

// Never block the Paho reader. Drop excess messages and coalesce overload reports.
func (c *MQTT) enqueue(session *mqttSession, m Message) {
	d := &c.dispatch
	queue := d.events
	if m.ResponseTopic != "" {
		queue = d.requests
	} else if len(m.CorrelationData) != 0 {
		queue = d.replies
	}
	select {
	case queue <- mqttDelivery{session, m}:
	default:
		select {
		case d.overload <- struct{}{}:
		default:
		}
	}
}

func (c *MQTT) deliver(item mqttDelivery) {
	c.mu.Lock()
	if c.ctx.Err() != nil || c.online.Load() != item.session {
		c.mu.Unlock()
		return
	}
	m := item.message
	sub, found := c.subs[m.Address]
	if !found {
		sub = c.matchWildcard(m.Address)
	}
	c.mu.Unlock()
	if sub.handler != nil {
		sub.handler(m)
	}
}

// matchWildcard runs with mu held. Filters cannot overlap.
func (c *MQTT) matchWildcard(topic string) mqttSubscription {
	if c.wildcards == nil {
		c.wildcards = []string{}
		for filter := range c.subs {
			if strings.Contains(filter, "+") {
				c.wildcards = append(c.wildcards, filter)
			}
		}
	}
	for _, filter := range c.wildcards {
		if overlapMQTT(filter, topic) {
			return c.subs[filter]
		}
	}
	return mqttSubscription{}
}
