package ipc

import (
	"testing"

	"github.com/nats-io/nats.go"
)

func BenchmarkRPCHeaders(b *testing.B) {
	const failure = "delivery_failed/rejected/nats"
	for _, tc := range []struct {
		name    string
		headers nats.Header
	}{
		{"absent", nil},
		{"deadline", nats.Header{deadlineHeader: {"4102444800000"}}},
		{"reply", nats.Header{errorHeader: {failure}}},
		{"mixed", nats.Header{"pareto-rpc-error": {failure}}},
		{"duplicate", nats.Header{errorHeader: {failure}, "pareto-rpc-error": {failure}}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m := &nats.Msg{Header: tc.headers}
			if tc.name == "deadline" {
				for range b.N {
					_, _ = RequestDeadline(m)
				}
				return
			}
			for range b.N {
				_, _ = ReplyData(m)
			}
		})
	}
}
