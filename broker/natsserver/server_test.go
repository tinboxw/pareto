package natsserver_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/zourva/pareto/broker/natsserver"
	"github.com/zourva/pareto/ipc"
)

func TestAuthenticatedRegistry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	server, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "fixture-token"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	address := server.Addr().String()
	if conn, err := nats.Connect("nats://" + address); err == nil {
		conn.Close()
		t.Fatal("anonymous connection accepted")
	}
	defaults := nats.GetDefaultOptions()
	defaults.MaxReconnect = -1
	for _, tc := range []struct {
		name, query string
		want        nats.Options
	}{
		{name: "defaults", want: defaults},
		{name: "configured", query: "?timeout=350ms&reconnect_wait=500ms&max_reconnects=0&ping_interval=20s&max_pings_out=3",
			want: nats.Options{Timeout: 350 * time.Millisecond, ReconnectWait: 500 * time.Millisecond,
				MaxReconnect: 0, PingInterval: 20 * time.Second, MaxPingsOut: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := "nats://fixture-token@" + address + tc.query
			m, err := ipc.NewMessager(&ipc.MessagerConf{
				BusConf: &ipc.BusConf{Type: ipc.InterProcBus, Broker: registry},
				RpcConf: &ipc.RPCConf{Type: ipc.InterProcRpc, Broker: registry},
			})
			if err != nil {
				t.Fatal(err)
			}
			bus, rpc := m.Bus.(*ipc.NatsBus), m.RPC.(*ipc.NatsRPC)
			defer bus.Close()
			defer rpc.Close()
			checkConnectionOptions(t, "bus", bus.Opts, tc.want)
			checkConnectionOptions(t, "rpc", rpc.Opts, tc.want)
		})
	}
	server.Close()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("embedded NATS did not release its listener: %v", err)
	}
	_ = listener.Close()
}

func checkConnectionOptions(t *testing.T, client string, got, want nats.Options) {
	t.Helper()
	if got.Timeout != want.Timeout || got.ReconnectWait != want.ReconnectWait ||
		got.MaxReconnect != want.MaxReconnect || got.PingInterval != want.PingInterval ||
		got.MaxPingsOut != want.MaxPingsOut {
		t.Errorf("%s options timeout=%v wait=%v retries=%d ping=%v outstanding=%d",
			client, got.Timeout, got.ReconnectWait, got.MaxReconnect, got.PingInterval, got.MaxPingsOut)
	}
}

func TestStartOnOccupiedPort(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	t.Run("client", func(t *testing.T) {
		checkBindError(t, natsserver.Config{Port: port, Token: "fixture-token"})
	})
	t.Run("monitor", func(t *testing.T) {
		checkBindError(t, natsserver.Config{Port: -1, MonitorPort: port, Token: "fixture-token"})
	})
}

func checkBindError(t *testing.T, cfg natsserver.Config) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	instance, err := natsserver.Start(ctx, cfg)
	if instance != nil {
		instance.Close()
	}
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a bind error, got %v", err)
	}
}

func TestCanceledStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "fixture-token"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled startup, got %v", err)
	}
}
