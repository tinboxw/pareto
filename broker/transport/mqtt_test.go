package transport_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/zourva/pareto/broker/transport"
)

func startMQTTBroker(t testing.TB, address string) (*mqtt.Server, string) {
	t.Helper()
	caps := mqtt.NewDefaultServerCapabilities()
	caps.MinimumProtocolVersion = 5
	server := mqtt.New(&mqtt.Options{Capabilities: caps})
	if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}
	listener := listeners.NewTCP(listeners.Config{ID: "test", Address: address})
	if err := server.AddListener(listener); err != nil {
		t.Fatal(err)
	}
	if err := server.Serve(); err != nil {
		_ = server.Close()
		t.Fatal(err)
	}
	return server, listener.Address()
}

func openTestMQTT(t testing.TB) (*transport.MQTT, context.Context) {
	t.Helper()
	server, address := startMQTTBroker(t, "127.0.0.1:0")
	t.Cleanup(func() { _ = server.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	client, err := transport.OpenMQTT(ctx, transport.MQTTConfig{URL: "tcp://" + address, ClientID: "test-client"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client, ctx
}

func TestMQTTBrokerPort(t *testing.T) {
	for _, uri := range []string{"tcp://localhost", "ssl://localhost", "mqtts://[::1]:8883"} {
		if err := (transport.MQTTConfig{URL: uri, ClientID: "port"}).Validate(); err != nil {
			t.Errorf("%s: %v", uri, err)
		}
	}
	for _, uri := range []string{"tcp://localhost:0", "ssl://localhost:65536", "mqtts://localhost:abc"} {
		if err := (transport.MQTTConfig{URL: uri, ClientID: "port"}).Validate(); err == nil {
			t.Errorf("invalid port accepted: %s", uri)
		}
	}
}

func TestMQTTPort(t *testing.T) {
	client, ctx := openTestMQTT(t)
	const topic = "test/status"
	seen := make(chan transport.Message, 1)
	stop, err := client.Subscribe(ctx, map[string]byte{topic: 1}, func(message transport.Message) {
		seen <- message
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := stop(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := client.Publish(ctx, transport.Publication{Address: topic, Data: []byte("up"), MQTTQoS: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-seen:
		if message.Address != topic || string(message.Data) != "up" || message.Retained {
			t.Fatalf("unexpected MQTT message: %+v", message)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func BenchmarkPublish(b *testing.B) {
	client, _ := openTestMQTT(b)
	message := transport.Publication{Address: "test/status", Data: []byte("up")}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		if err := client.Publish(ctx, message); err != nil {
			b.Fatal(err)
		}
	}
}

// Paho can send a heartbeat immediately after connecting. Respond independently of test traffic.
func nextPacket(conn net.Conn) (*packets.ControlPacket, error) {
	for {
		p, err := packets.ReadPacket(conn)
		if err != nil || p.Type != packets.PINGREQ {
			return p, err
		}
		if _, err = packets.NewControlPacket(packets.PINGRESP).WriteTo(conn); err != nil {
			return nil, err
		}
	}
}

func TestMQTTPublishWaitsForSubscriptionRestore(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()

	const topic = "test/reconnect"
	drop := make(chan struct{})
	restoring := make(chan struct{})
	acknowledge := make(chan struct{})
	brokerDone := make(chan error, 1)
	wait := func(signal <-chan struct{}) error {
		select {
		case <-signal:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	serve := func(reconnecting bool) error {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		defer conn.Close()
		deadline, _ := ctx.Deadline()
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
		hello, err := nextPacket(conn)
		if err != nil {
			return err
		}
		connect, ok := hello.Content.(*packets.Connect)
		if !ok || connect.ProtocolVersion != 5 || !connect.CleanStart {
			return fmt.Errorf("expected MQTT 5 clean start")
		}
		if _, err := packets.NewControlPacket(packets.CONNACK).WriteTo(conn); err != nil {
			return err
		}
		packet, err := nextPacket(conn)
		if err != nil {
			return err
		}
		sub, ok := packet.Content.(*packets.Subscribe)
		if !ok || len(sub.Subscriptions) != 1 || sub.Subscriptions[0].Topic != topic {
			return fmt.Errorf("expected subscribe to %s, got %v", topic, packet)
		}
		if reconnecting {
			close(restoring)
			if err := wait(acknowledge); err != nil {
				return err
			}
			// Keep the connection open when the first restore is denied. The client
			// must subscribe again before it can publish or signal a ready generation.
			denied := packets.NewControlPacket(packets.SUBACK).Content.(*packets.Suback)
			denied.PacketID, denied.Reasons = sub.PacketID, []byte{0x80}
			if _, err := denied.WriteTo(conn); err != nil {
				return err
			}
			packet, err = nextPacket(conn)
			if err != nil {
				return err
			}
			sub, ok = packet.Content.(*packets.Subscribe)
			if !ok || len(sub.Subscriptions) != 1 || sub.Subscriptions[0].Topic != topic {
				return fmt.Errorf("expected subscribe retry on existing connection, got %v", packet)
			}
		}
		ack := packets.NewControlPacket(packets.SUBACK).Content.(*packets.Suback)
		ack.PacketID, ack.Reasons = sub.PacketID, []byte{1}
		if _, err := ack.WriteTo(conn); err != nil {
			return err
		}
		if !reconnecting {
			return wait(drop)
		}
		packet, err = nextPacket(conn)
		if err != nil {
			return err
		}
		publication, ok := packet.Content.(*packets.Publish)
		if !ok || string(publication.Payload) != "after restore" {
			return fmt.Errorf("expected a publication after SUBACK, got %v", packet)
		}
		return nil
	}
	go func() {
		if err := serve(false); err != nil {
			brokerDone <- err
			return
		}
		brokerDone <- serve(true)
	}()

	client, err := transport.OpenMQTT(ctx, transport.MQTTConfig{URL: "tcp://" + listener.Addr().String(), ClientID: "reconnect-test"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		client.Close()
	}()
	if _, err := client.Subscribe(ctx, map[string]byte{topic: 1}, func(transport.Message) {}); err != nil {
		t.Fatal(err)
	}
	first := client.SessionDone()
	close(drop)
	if err := wait(restoring); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first:
	default:
		t.Fatal("lost session still active")
	}
	if client.SessionDone() != nil {
		t.Fatal("new session exposed before SUBACK")
	}
	if err := client.Publish(ctx, transport.Publication{Address: topic, Data: []byte("too early")}); err == nil || !strings.Contains(err.Error(), "subscriptions are not ready") {
		t.Fatalf("publication while waiting for SUBACK: %v", err)
	}
	close(acknowledge)

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := client.Publish(ctx, transport.Publication{Address: topic, Data: []byte("after restore")})
		if err == nil {
			break
		}
		if !strings.Contains(err.Error(), "subscriptions are not ready") {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	select {
	case err := <-brokerDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestMQTTWildcardChanges(t *testing.T) {
	client, ctx := openTestMQTT(t)
	seen := make(chan string, 2)
	for _, filter := range []string{"test/+/position", "test/car/+"} {
		stop, err := client.Subscribe(ctx, map[string]byte{filter: 1}, func(m transport.Message) { seen <- m.Address })
		if err != nil {
			t.Fatal(err)
		}
		const topic = "test/car/position"
		if err := client.Publish(ctx, transport.Publication{Address: topic, MQTTQoS: 1}); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-seen:
			if got != topic {
				t.Fatal(got)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
