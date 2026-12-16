package transport

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/zourva/pareto/broker/natsserver"
)

func TestDirectNATSUsesRegistryURLOptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	broker, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "fixture-token"})
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	address := "nats://fixture-token@" + broker.Addr().String()
	plain, err := OpenNATS(address, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if plain.conn.Opts.Timeout != nats.DefaultTimeout {
		t.Fatalf("direct NATS default timeout is %v", plain.conn.Opts.Timeout)
	}

	client, err := OpenNATS(address+"?timeout=350ms&reconnect_wait=500ms&max_reconnects=0&ping_interval=20s&max_pings_out=3", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	opts := client.conn.Opts
	if opts.Timeout != 350*time.Millisecond || opts.ReconnectWait != 500*time.Millisecond ||
		opts.MaxReconnect != 0 || opts.PingInterval != 20*time.Second || opts.MaxPingsOut != 3 {
		t.Fatal("direct NATS did not apply the registry URI options")
	}
}
