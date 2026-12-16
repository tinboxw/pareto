package ipc

import (
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestRequestDeadline(t *testing.T) {
	m := nats.NewMsg("rpc")
	if d, err := RequestDeadline(m); err != nil || !d.IsZero() {
		t.Fatal("native request without a deadline", d, err)
	}
	future := time.Now().Add(time.Minute).UnixMilli()
	ms := strconv.FormatInt(future, 10)
	m.Header.Set(deadlineHeader, ms)
	if d, err := RequestDeadline(m); err != nil || d.UnixMilli() != future {
		t.Fatal("wrong deadline", d, err)
	}
	for _, values := range [][]string{{"1"}, {""}, {"invalid"}, {ms, ms}} {
		m.Header[deadlineHeader] = values
		if _, err := RequestDeadline(m); err == nil {
			t.Fatalf("invalid deadline accepted: %q", values)
		}
	}
}

func TestReplyHeaderIdentity(t *testing.T) {
	const value = "delivery_failed/rejected/nats"
	m := nats.NewMsg("test")
	m.Header["pareto-rpc-error"] = []string{value}
	if _, err := ReplyData(m); err == nil || err.(*RPCError).Reason != "rejected" {
		t.Fatalf("case insensitive error: %v", err)
	}
	for _, values := range [][]string{{value}, {""}, {value, value}} {
		m.Header[errorHeader] = values
		if _, err := ReplyData(m); err == nil || err.(*RPCError).Reason != "invalid_reply" {
			t.Fatalf("ambiguous error: %v", err)
		}
	}
	delete(m.Header, "pareto-rpc-error")
	for _, value := range []string{"", "invalid", value + "/extra", value + "/"} {
		m.Header.Set(errorHeader, value)
		if _, err := ReplyData(m); err == nil {
			t.Fatalf("accepted %q", value)
		}
	}
	m.Header.Set(errorHeader, value)
	m.Data = []byte("conflicting")
	if _, err := ReplyData(m); err == nil {
		t.Fatal("accepted data with error header")
	}
}
