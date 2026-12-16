//go:build stress

package transport_test

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/broker/natsserver"
	"github.com/zourva/pareto/broker/transport"
	"github.com/zourva/pareto/ipc"
	"github.com/zourva/pareto/service"
)

var soak = flag.Duration("soak", 0, "time to repeat MQTT 5 and NATS round trips")

func localNATS(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	broker, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "stress"})
	require.NoError(t, err)
	t.Cleanup(broker.Close)
	return "nats://stress@" + broker.Addr().String()
}

func sample(label string, count int) {
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	fmt.Printf("time=%s test=%s count=%d goroutines=%d heap_bytes=%d\n", time.Now().Format(time.RFC3339), label, count, runtime.NumGoroutine(), mem.HeapAlloc)
}

func TestServiceCycles(t *testing.T) {
	addr := localNATS(t)
	require.NotNil(t, service.EnableMonitor(addr))
	defer service.DisableMonitor()
	owner := service.NewMetaService(&service.Descriptor{Name: "owner", Registry: addr})
	require.NotNil(t, owner)
	defer owner.CloseMessaging()
	m := owner.Messager()
	rpc := m.RPC.(*ipc.NatsRPC)
	s := service.NewMetaService(&service.Descriptor{Name: "echo", Registry: addr},
		service.WithMessager(m), service.WithPrivateChannelHandler(func(data []byte) ([]byte, error) { return data, nil }))
	require.NotNil(t, s)
	defer service.Stop(s)
	for i := 1; i <= 1000; i++ {
		require.True(t, service.Start(s))
		data := binary.BigEndian.AppendUint64(nil, uint64(i))
		reply, err := s.CallMethod(service.EndpointServiceRRHandlePrefix+s.Name(), data, time.Second)
		require.NoError(t, err)
		require.Equal(t, data, reply)
		service.Stop(s)
		require.Equal(t, service.Stopped, s.State())
		// NATS keeps its request multiplexer across calls.
		require.Equal(t, 1, rpc.NumSubscriptions())
		if i == 1 || i%250 == 0 {
			sample(t.Name(), i)
		}
	}
}

func TestOrderedNATSMessages(t *testing.T) {
	addr := localNATS(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sender, err := transport.OpenNATS(addr, nil, nil)
	require.NoError(t, err)
	defer sender.Close()
	receiver, err := transport.OpenNATS(addr, nil, nil)
	require.NoError(t, err)
	defer receiver.Close()
	// Bound outstanding messages so the receiver never needs an unbounded queue.
	const batch = 1000
	received := make(chan []byte, batch)
	stop, err := receiver.Subscribe(ctx, map[string]byte{"stress.seq": 0}, func(msg transport.Message) {
		select {
		case received <- msg.Data:
		case <-ctx.Done():
		}
	})
	require.NoError(t, err)
	defer stop(ctx)
	for base := 0; base < 1_000_000; base += batch {
		for k := 1; k <= batch; k++ {
			data := binary.BigEndian.AppendUint64(nil, uint64(base+k))
			if err := sender.Publish(ctx, transport.Publication{Address: "stress.seq", Data: data}); err != nil {
				t.Fatal(err)
			}
		}
		for k := 1; k <= batch; k++ {
			select {
			case data := <-received:
				if len(data) != 8 || binary.BigEndian.Uint64(data) != uint64(base+k) {
					t.Fatalf("unexpected payload %x at %d", data, base+k)
				}
			case <-ctx.Done():
				t.Fatalf("message %d: %v", base+k, ctx.Err())
			}
		}
		if (base+batch)%250_000 == 0 {
			sample(t.Name(), base+batch)
		}
	}
}

func TestMQTTBrokerRestarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	broker, addr := startMQTTBroker(t, "127.0.0.1:0")
	defer func() {
		if broker != nil {
			_ = broker.Close()
		}
	}()
	client, err := transport.OpenMQTT(ctx, transport.MQTTConfig{URL: "tcp://" + addr, ClientID: "reconnect"})
	require.NoError(t, err)
	defer client.Close()
	events, release := client.ReadyEvents()
	defer release()
	seen := make(chan transport.Message, 1)
	stop, err := client.Subscribe(ctx, map[string]byte{"stress/probe": 1}, func(m transport.Message) {
		select {
		case seen <- m:
		case <-ctx.Done():
		}
	})
	require.NoError(t, err)
	defer stop(ctx)
	for i := 0; i <= 100; i++ {
		if i > 0 {
			err := broker.Close()
			broker = nil
			require.NoError(t, err)
			broker, _ = startMQTTBroker(t, addr)
		}
		select {
		case <-events:
		case <-time.After(5 * time.Second):
			t.Fatalf("session %d not restored", i)
		}
		msg := transport.Publication{Address: "stress/probe", MQTTQoS: 1, Data: []byte{byte(i)}}
		require.NoError(t, client.Publish(ctx, msg))
		select {
		case m := <-seen:
			require.Equal(t, msg.Data, m.Data)
		case <-time.After(5 * time.Second):
			t.Fatalf("no delivery on session %d", i)
		}
		if i%25 == 0 {
			sample(t.Name(), i)
		}
	}
}

// TestBrokerSoak checks a fresh MQTT 5 delivery and a NATS request on each tick.
// Run with go test -tags stress -run '^TestBrokerSoak$' -timeout 25h -soak=24h.
func TestBrokerSoak(t *testing.T) {
	if *soak <= 0 {
		t.Skip("specify a positive -soak duration")
	}
	addr := localNATS(t)
	require.NotNil(t, service.EnableMonitor(addr))
	defer service.DisableMonitor()
	s := service.NewMetaService(&service.Descriptor{Name: "echo", Registry: addr},
		service.WithPrivateChannelHandler(func(data []byte) ([]byte, error) { return data, nil }))
	require.NotNil(t, s)
	require.True(t, service.Start(s))
	defer service.Stop(s)
	port, err := transport.OpenNATS(addr, nil, nil)
	require.NoError(t, err)
	defer port.Close()
	client, ctx := openTestMQTT(t)
	seen := make(chan transport.Message, 1)
	stop, err := client.Subscribe(ctx, map[string]byte{"soak/echo": 1}, func(msg transport.Message) {
		select {
		case seen <- msg:
		default:
			t.Error("unexpected extra delivery")
		}
	})
	require.NoError(t, err)
	defer stop(context.Background())

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	start := time.Now()
	next := start.Add(time.Minute)
	for i := 1; ; i++ {
		data := binary.BigEndian.AppendUint64(nil, uint64(i))
		checkRoundTrip(t, client, port, seen, data)
		if i == 1 || time.Now().After(next) || time.Since(start) >= *soak {
			sample(t.Name(), i)
			next = time.Now().Add(time.Minute)
		}
		if time.Since(start) >= *soak {
			return
		}
		<-ticker.C
	}
}

func checkRoundTrip(t *testing.T, client *transport.MQTT, port *transport.NATS, seen <-chan transport.Message, data []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msg := transport.Publication{Address: "soak/echo", Data: data, MQTTQoS: 1, ResponseTopic: "soak/reply", CorrelationData: data}
	require.NoError(t, client.Publish(ctx, msg))
	select {
	case got := <-seen:
		require.Equal(t, msg.ResponseTopic, got.ResponseTopic)
		require.Equal(t, data, got.CorrelationData)
		reply, err := port.Request(ctx, service.EndpointServiceRRHandlePrefix+"echo", got.Data)
		require.NoError(t, err)
		require.Equal(t, data, reply)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
