package ipc_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/broker/natsserver"
	"github.com/zourva/pareto/ipc"
)

// Use separate loopback listeners so the tests do not depend on port 4222.
func TestNewMessager(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	server, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	broker := "nats://test@" + server.Addr().String()
	cfg := &ipc.MessagerConf{
		BusConf: &ipc.BusConf{Name: "test-bus", Type: ipc.InterProcBus, Broker: broker},
		RpcConf: &ipc.RPCConf{Name: "test-rpc", Type: ipc.InterProcRpc, Broker: broker},
	}
	m, err := ipc.NewMessager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	m.Bus.(*ipc.NatsBus).Close()
	m.RPC.(*ipc.NatsRPC).Close()
	server.Close()
	if m, err = ipc.NewMessager(cfg); err == nil || m != nil {
		t.Fatal("connected after shutdown")
	}
}

func TestMessagerDiagnostics(t *testing.T) {
	var buf bytes.Buffer
	out := logrus.StandardLogger().Out
	logrus.SetOutput(&buf)
	defer logrus.SetOutput(out)
	conf := &ipc.MessagerConf{
		BusConf: &ipc.BusConf{Name: "events", Type: ipc.InnerProcBus},
		RpcConf: &ipc.RPCConf{Name: "requests", Type: ipc.InnerProcRpc},
	}
	m, err := ipc.NewMessager(conf)
	require.NoError(t, err)
	m.Close()
	conf.RpcConf.Type = 0
	_, err = ipc.NewMessager(conf)
	require.Error(t, err)
	for _, field := range []string{"component=ipc", "bus created", "RPC created", "messager created", "name=events", "name=requests", "RPC creation failed"} {
		require.Contains(t, buf.String(), field)
	}
}
