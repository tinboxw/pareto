package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/ipc"
)

func borrowedMessager(t *testing.T, network string) *ipc.Messager {
	t.Helper()
	if network == "nats" {
		owner := NewMetaService(&Descriptor{Name: "owner", Registry: testRegistry(t)})
		require.NotNil(t, owner)
		t.Cleanup(owner.CloseMessaging)
		return owner.Messager()
	}
	m, err := ipc.NewMessager(&ipc.MessagerConf{
		BusConf: &ipc.BusConf{Type: ipc.InnerProcBus},
		RpcConf: &ipc.RPCConf{Type: ipc.InnerProcRpc},
	})
	require.NoError(t, err)
	t.Cleanup(m.Close)
	return m
}

func TestBorrowedMessaging(t *testing.T) {
	for _, network := range []string{"local", "nats"} {
		t.Run(network, func(t *testing.T) { checkBorrowedMessaging(t, borrowedMessager(t, network)) })
	}
}

func checkBorrowedMessaging(t *testing.T, m *ipc.Messager) {
	echo := func(data []byte) ([]byte, error) { return data, nil }
	service := func(name string) *MetaService {
		s := NewMetaService(&Descriptor{Name: name, Registry: "shared"},
			WithMessager(m), WithPrivateChannelHandler(echo))
		require.NotNil(t, s)
		require.True(t, Start(s))
		t.Cleanup(func() {
			if s.State() != Stopped {
				Stop(s)
			}
		})
		return s
	}
	first, other := service("first"), service("other")
	require.NoError(t, first.BindRelay("relay", echo))
	replies := make(chan string, 4)
	require.NoError(t, first.Listen("events", func([]byte) { replies <- "first" }))
	require.NoError(t, other.Listen("events", func([]byte) { replies <- "other" }))
	call := func(name string) {
		t.Helper()
		reply, err := other.ForwardTo(name, time.Second)([]byte("ping"))
		require.NoError(t, err)
		require.Equal(t, "ping", string(reply))
	}
	method := EndpointServiceRRHandlePrefix + "first"
	call(method)
	call("relay")
	Stop(first)
	first.CloseMessaging()
	require.Error(t, first.Listen("late", func([]byte) {}))
	require.Error(t, first.ExposeMethod("late", echo))
	for _, target := range []string{method, "relay"} {
		_, err := other.CallMethod(target, nil, time.Second)
		var failure *ipc.RPCError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "no_responders", failure.Reason)
	}
	call(EndpointServiceRRHandlePrefix + "other")
	require.NoError(t, other.BindRelay("relay", echo))
	call("relay")
	require.NoError(t, other.Notify("events", nil))
	select {
	case name := <-replies:
		require.Equal(t, "other", name)
	case <-time.After(time.Second):
		t.Fatal("remaining service lost its subscription")
	}
	select {
	case name := <-replies:
		t.Fatalf("unexpected extra callback from %s", name)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestFailedStartReleasesBorrowedBindings(t *testing.T) {
	owner := NewMetaService(&Descriptor{Name: "owner", Registry: testRegistry(t)})
	require.NotNil(t, owner)
	t.Cleanup(owner.CloseMessaging)
	s := &failedService{NewMetaService(&Descriptor{Name: "failed", Registry: "shared"},
		WithMessager(owner.Messager()), WithPrivateChannelHandler(func([]byte) ([]byte, error) { return nil, nil }))}
	require.False(t, Start(s))
	require.False(t, owner.Messager().RPC.(*ipc.NatsRPC).IsClosed())
	_, err := owner.CallMethod(EndpointServiceRRHandlePrefix+s.Name(), nil, time.Second)
	var failure *ipc.RPCError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, "no_responders", failure.Reason)
}

func TestRestartWithBorrowedMessaging(t *testing.T) {
	m, err := ipc.NewMessager(&ipc.MessagerConf{
		BusConf: &ipc.BusConf{Type: ipc.InnerProcBus},
		RpcConf: &ipc.RPCConf{Type: ipc.InnerProcRpc},
	})
	require.NoError(t, err)
	defer m.Close()
	s := NewMetaService(&Descriptor{Name: "reusable", Registry: "local"}, WithMessager(m),
		WithPrivateChannelHandler(func(data []byte) ([]byte, error) { return data, nil }))
	for range 2 {
		require.True(t, Start(s))
		require.False(t, Start(s))
		require.NoError(t, s.Listen("events", func([]byte) {}))
		reply, err := s.CallMethod(EndpointServiceRRHandlePrefix+s.Name(), []byte("ok"), time.Second)
		require.NoError(t, err)
		require.Equal(t, "ok", string(reply))
		Stop(s)
		require.Error(t, s.Listen("late", func([]byte) {}))
	}
}

func TestRegistrationRequiresBothTransports(t *testing.T) {
	for _, conf := range []*ipc.MessagerConf{
		{BusConf: &ipc.BusConf{Type: ipc.InnerProcBus}},
		{RpcConf: &ipc.RPCConf{Type: ipc.InnerProcRpc}},
	} {
		m, err := ipc.NewMessager(conf)
		require.NoError(t, err)
		require.Nil(t, NewMetaService(&Descriptor{Name: "incomplete", Registry: "local"}, WithMessager(m)))
		m.Close()
	}
}

func TestDeniedSubscriptionsFailBeforeServiceStarts(t *testing.T) {
	const name = "restricted"
	broker, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		Users: []*server.User{{
			Username: "local", Password: "test",
			Permissions: &server.Permissions{Subscribe: &server.SubjectPermission{
				Deny: []string{EndpointServiceRRHandlePrefix + name, "denied"},
			}},
		}},
	})
	require.NoError(t, err)
	go broker.Start()
	defer func() { broker.Shutdown(); broker.WaitForShutdown() }()
	require.True(t, broker.ReadyForConnections(3*time.Second))

	owner := NewMetaService(&Descriptor{Name: "owner", Registry: "nats://local:test@" + broker.Addr().String()})
	require.NotNil(t, owner)
	defer owner.CloseMessaging()
	m := owner.Messager()
	bus, rpc := m.Bus.(*ipc.NatsBus), m.RPC.(*ipc.NatsRPC)
	require.ErrorIs(t, owner.Listen("denied", func([]byte) {}), nats.ErrPermissionViolation)
	require.Zero(t, bus.NumSubscriptions())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	undo, err := ipc.SubscribeNATS(ctx, bus.Conn, []string{"allowed", "denied"}, func(*nats.Msg) {})
	require.ErrorIs(t, err, nats.ErrPermissionViolation)
	require.Nil(t, undo)
	require.Zero(t, bus.NumSubscriptions(), "a rejected batch must release every registration")
	require.NoError(t, owner.Listen("allowed", func([]byte) {}))
	s := NewMetaService(&Descriptor{Name: name, Registry: "shared"}, WithMessager(m),
		WithPrivateChannelHandler(func([]byte) ([]byte, error) { return nil, nil }))
	require.False(t, Start(s))
	require.Equal(t, Stopped, s.State())
	require.ErrorIs(t, rpc.LastError(), nats.ErrPermissionViolation)
	require.NoError(t, owner.ExposeMethod("allowed", func([]byte) ([]byte, error) { return nil, nil }))
}

type rejectedBinding struct{ *MetaService }

func (s *rejectedBinding) AfterRegistered() error { return errors.New("test binding rejected") }

func TestRejectedRegistrationKeepsLiveService(t *testing.T) {
	addr := testRegistry(t)
	m := EnableMonitor(addr)
	require.NotNil(t, m)
	defer DisableMonitor()
	desc := &Descriptor{Name: "audit-peer", Registry: addr}
	first := NewMetaService(desc, WithStatusConfig(&StatusConf{Interval: 60}),
		WithPrivateChannelHandler(func(data []byte) ([]byte, error) { return data, nil }))
	require.NotNil(t, first)
	require.True(t, Start(first))
	defer Stop(first)
	require.Eventually(t, func() bool {
		cur := m.GetStatus(desc.Name)
		return cur != nil && cur.State == Servicing
	}, 2*time.Second, time.Millisecond)
	another := &rejectedBinding{NewMetaService(desc, WithMessager(first.Messager()))}
	require.NotNil(t, another.MetaService)
	require.False(t, Start(another))
	silent := NewMetaService(desc, WithMessager(first.Messager()), WithStatusConfig(&StatusConf{}))
	require.NotNil(t, silent)
	require.True(t, Start(silent))
	Stop(silent)
	// All clients publish through the same connection. A later frame is a barrier for the registry.
	barrier, err := json.Marshal(Status{Name: "barrier", State: Servicing})
	require.NoError(t, err)
	require.NoError(t, first.Notify(EndpointServiceStatus, barrier))
	require.Eventually(t, func() bool { return m.GetStatus("barrier") != nil }, 2*time.Second, time.Millisecond)
	reply, err := first.CallMethod(EndpointServiceRRHandlePrefix+desc.Name, []byte("still-live"), time.Second)
	require.NoError(t, err)
	require.Equal(t, "still-live", string(reply))
	status := m.GetStatus(desc.Name)
	require.NotNil(t, status)
	require.Equal(t, Servicing, status.State)
}

func TestClosedBorrowedMessaging(t *testing.T) {
	for _, network := range []string{"local", "nats"} {
		for _, part := range []string{"bus", "rpc", "both"} {
			t.Run(network+"/"+part, func(t *testing.T) {
				m := borrowedMessager(t, network)
				s := NewMetaService(&Descriptor{Name: "borrower", Registry: "shared"}, WithMessager(m))
				require.NotNil(t, s)
				require.True(t, Start(s))
				Stop(s)
				switch part {
				case "bus":
					m.Bus.Close()
				case "rpc":
					m.RPC.Close()
				case "both":
					m.Close()
				}
				defer Stop(s)
				require.False(t, Start(s))
				require.Equal(t, Stopped, s.State())
				require.Error(t, s.Listen("probe", func([]byte) {}))
			})
		}
	}
}
