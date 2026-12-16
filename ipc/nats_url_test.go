package ipc

import (
	"testing"
	"time"
)

func TestParseNATSURL(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  NATSURL
	}{
		{"nats://127.0.0.1:4222", NATSURL{Address: "nats://127.0.0.1:4222", maxReconnects: -1}},
		{"wss://example.test/nats?message=hello%20world", NATSURL{Address: "wss://example.test/nats?message=hello%20world", maxReconnects: -1}},
		{"wss://example.test/nats?mode=test&timeout=1s&reconnect_wait=500ms&max_reconnects=0,ping-host:4222?timeout=1000ms&ping_interval=20s&max_pings_out=3",
			NATSURL{Address: "wss://example.test/nats?mode=test,ping-host:4222", Timeout: time.Second,
				reconnectWait: 500 * time.Millisecond, maxReconnects: 0, pingInterval: 20 * time.Second, maxPingsOut: 3}},
		{"nats://one?max_reconnects=-1,nats://two?max_reconnects=-1", NATSURL{Address: "nats://one,nats://two", maxReconnects: -1}},
	} {
		got, err := ParseNATSURL(tc.input)
		if err != nil || got != tc.want {
			t.Errorf("%s returned (%+v, %v), want %+v", tc.input, got, err, tc.want)
		}
	}
}

func TestParseNATSURLRejectsInvalidOptions(t *testing.T) {
	for _, address := range []string{
		"nats://localhost?timeout=5",
		"nats://localhost?timeout=0s",
		"nats://localhost?timeout=1s&timeout=2s",
		"nats://one?timeout=1s,nats://two?timeout=2s",
		"nats://localhost?reconnect_wait=-1s",
		"nats://localhost?max_reconnects=-2",
		"nats://one?max_reconnects=0,nats://two?max_reconnects=3",
		"nats://localhost?max_pings_out=0",
		"nats://localhost?ping_interval=0s",
	} {
		if _, err := ParseNATSURL(address); err == nil {
			t.Errorf("%s should be rejected", address)
		}
	}
}
