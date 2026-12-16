package ipc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/broker/natsserver"
	"github.com/zourva/pareto/ipc"
)

func TestSubscriptionIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	server, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "test"})
	require.NoError(t, err)
	defer server.Close()
	for _, conf := range []*ipc.BusConf{nil, {Type: ipc.InterProcBus, Broker: "nats://test@" + server.Addr().String()}} {
		bus, err := ipc.NewBus(conf)
		require.NoError(t, err)
		defer bus.Close()
		received := make(chan string, 8)
		bind := func(name string) ipc.Handler { return func([]byte) { received <- name } }
		a, err := bus.Subscribe("events", bind("a"))
		require.NoError(t, err)
		b, err := bus.Subscribe("events", bind("b"))
		require.NoError(t, err)
		require.NoError(t, b())
		require.NoError(t, b())
		if n, ok := bus.(*ipc.NatsBus); ok {
			require.Equal(t, 1, n.NumSubscriptions())
		}
		require.NoError(t, bus.Publish("events", nil))
		select {
		case got := <-received:
			require.Equal(t, "a", got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.NoError(t, a())
		if n, ok := bus.(*ipc.NatsBus); ok {
			require.Zero(t, n.NumSubscriptions())
		}
		_, err = bus.SubscribeOnce("events", bind("once"))
		require.NoError(t, err)
		for range 3 {
			require.NoError(t, bus.Publish("events", nil))
		}
		select {
		case got := <-received:
			require.Equal(t, "once", got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case got := <-received:
			t.Fatalf("unexpected callback %q", got)
		case <-time.After(30 * time.Millisecond):
		}
	}
}

func TestLocalRPC(t *testing.T) {
	rpc, err := ipc.NewRPC(nil)
	require.NoError(t, err)
	defer rpc.Close()
	ctx := context.Background()
	_, err = rpc.Call(ctx, "unknown", nil)
	var failure *ipc.RPCError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, "no_responders", failure.Reason)
	require.NoError(t, rpc.Expose("echo", func(b []byte) ([]byte, error) { return b, nil }))
	result, err := rpc.Call(ctx, "echo", []byte("ok"))
	require.NoError(t, err)
	require.Equal(t, "ok", string(result))
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	require.NoError(t, rpc.Expose("slow", func([]byte) ([]byte, error) {
		close(started)
		<-release
		return nil, nil
	}))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := rpc.Call(ctx, "slow", nil); done <- err }()
	select {
	case <-started:
		cancel()
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	select {
	case err := <-done:
		require.True(t, errors.Is(err, context.Canceled))
	case <-time.After(time.Second):
		t.Fatal("Call ignored cancellation")
	}
}

func TestRPCBindingIdentity(t *testing.T) {
	rpc := ipc.NewInProcRPC()
	defer rpc.Close()
	echo := func(data []byte) ([]byte, error) { return data, nil }
	cancel, err := rpc.Bind("echo", echo)
	require.NoError(t, err)
	_, err = rpc.Bind("echo", echo)
	require.Error(t, err)
	require.NoError(t, cancel())
	release, err := rpc.Bind("echo", echo)
	require.NoError(t, err)
	require.NoError(t, cancel())
	got, err := rpc.Call(context.Background(), "echo", []byte("second"))
	require.NoError(t, err)
	require.Equal(t, "second", string(got))
	require.NoError(t, release())
	_, err = rpc.Call(context.Background(), "echo", nil)
	require.Error(t, err)
}
