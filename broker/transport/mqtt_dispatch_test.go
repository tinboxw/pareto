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
	for range mqttQueueSize + 1 {
		client.enqueue(session, req)
	}
	select {
	case err := <-overload:
		require.True(t, errors.Is(err, ErrMQTTOverloaded))
	case <-ctx.Done():
		t.Fatal("queue overflow not reported")
	}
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
