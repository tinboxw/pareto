package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/zourva/pareto/broker/natsserver"
	"github.com/zourva/pareto/ipc"
)

func TestNATSReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	b, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	url := "nats://test@" + b.Addr().String()
	rpc, err := ipc.NewNatsRPC(&ipc.RPCConf{Broker: url})
	if err != nil {
		t.Fatal(err)
	}
	nc := rpc.(*ipc.NatsRPC).Conn
	defer nc.Close()
	if err := rpc.Expose("echo", func(data []byte) ([]byte, error) {
		switch string(data) {
		case "fail":
			return nil, &ipc.RPCError{Code: ipc.DeliveryFailed, Reason: "rejected", Stage: "handler"}
		case "secret":
			return nil, errors.New("confidential")
		}
		return data, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ subject, input, reason string }{
		{"echo", "", ""}, {"echo", "normal", ""}, {"echo", "fail", "rejected"}, {"echo", "secret", "handler_failed"}, {"missing", "call", "no_responders"},
	} {
		data, err := rpc.Call(ctx, tc.subject, []byte(tc.input))
		var f *ipc.RPCError
		if tc.reason == "" {
			if err != nil || string(data) != tc.input {
				t.Fatal(tc, err)
			}
		} else if !errors.As(err, &f) || f.Reason != tc.reason {
			t.Fatal(tc, err)
		}
	}
	for _, borrow := range []bool{true, false} {
		var port *NATS
		if borrow {
			port, err = OpenNATS("", nc, nil)
		} else {
			port, err = OpenNATS(url, nil, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		if port.conn.Opts.ReconnectBufSize >= 0 {
			t.Fatal("RPC buffered on reconnect")
		}
		stop, err := port.Subscribe(ctx, map[string]byte{"test": 0}, func(m Message) {
			if m.Respond != nil {
				_ = m.Respond(m.Data)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		data, err := port.Request(ctx, "test", []byte("ok"))
		if err != nil || string(data) != "ok" {
			t.Fatal(err)
		}
		if err = stop(ctx); err != nil {
			t.Fatal(err)
		}
		port.Close()
		if !nc.IsConnected() {
			t.Fatal("borrowed connection closed")
		}
	}
	m := nats.NewMsg("reply")
	m.Header.Set("Pareto-Rpc-Error", "unknown")
	if _, err := ipc.ReplyData(m); err == nil {
		t.Fatal("malformed header")
	}
}
