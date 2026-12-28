package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMQTTFilters(t *testing.T) {
	c := &MQTT{subs: map[string]mqttSubscription{"cars/+/gps": {}}}
	for _, batch := range []map[string]byte{
		{"cars/id/gps": 0}, {"cars/id/+": 1}, {"local/one": 1, "local/+": 1}, {"invalid/a+": 0},
	} {
		_, err := c.checkFilters(batch)
		require.Error(t, err)
	}
	_, err := c.checkFilters(map[string]byte{"cars/id/health": 1, "cars/+": 1, "$SYS/status": 1})
	require.NoError(t, err)
}

func TestMQTTBoundedDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	session := new(mqttSession)
	started := make(chan struct{}, mqttRequestWorkers+1)
	release := make(chan struct{})
	events := make(chan byte, 4)
	replies := make(chan struct{}, 1)
	overload := make(chan error, 1)
	client := &MQTT{ctx: ctx, subs: map[string]mqttSubscription{
		"request": {handler: func(Message) { started <- struct{}{}; <-release }},
		"event":   {handler: func(m Message) { events <- m.Data[0] }},
		"reply":   {handler: func(Message) { replies <- struct{}{} }},
	}}
	client.online.Store(session)
	client.startDispatch(func(err error) { overload <- err })
	defer func() { cancel(); close(release); client.dispatch.workers.Wait() }()
	req := Message{Address: "request", ResponseTopic: "reply"}
	for range mqttRequestWorkers {
		client.enqueue(session, req)
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("request workers blocked")
		}
	}
	const excess = 53
	for range mqttQueueSize + excess {
		client.enqueue(session, req)
	}
	var dropped uint64
	for dropped < excess {
		select {
		case err := <-overload:
			require.ErrorIs(t, err, ErrMQTTOverloaded)
			var full *MQTTQueueOverflow
			require.True(t, errors.As(err, &full))
			require.Positive(t, full.Dropped)
			dropped += full.Dropped
		case <-ctx.Done():
			t.Fatalf("only %d drops reported", dropped)
		}
	}
	require.Equal(t, uint64(excess), dropped)
	require.Empty(t, started)
	client.enqueue(session, Message{Address: "reply", CorrelationData: []byte("id")})
	select {
	case <-replies:
	case <-ctx.Done():
		t.Fatal("reply blocked by requests")
	}
	for i := range 4 {
		client.enqueue(session, Message{Address: "event", Data: []byte{byte(i)}})
	}
	for i := range 4 {
		select {
		case got := <-events:
			require.Equal(t, byte(i), got)
		case <-ctx.Done():
			t.Fatal("events blocked by requests")
		}
	}
}

func TestMQTTDispatchRetainsQueueEntryTime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	session := new(mqttSession)
	release := make(chan struct{})
	got := make(chan time.Time, 1)
	c := &MQTT{ctx: ctx, subs: map[string]mqttSubscription{
		"hold": {handler: func(Message) {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}},
		"next": {handler: func(m Message) { got <- m.ReceivedAt }},
	}}
	c.online.Store(session)
	c.startDispatch(nil)
	defer func() { cancel(); c.dispatch.workers.Wait() }()
	c.enqueue(session, Message{Address: "hold"})
	before := time.Now()
	c.enqueue(session, Message{Address: "next"})
	after := time.Now()
	close(release)
	select {
	case at := <-got:
		require.False(t, at.Before(before) || at.After(after))
	case <-ctx.Done():
		t.Fatal("queued event was not delivered")
	}
}
