package natsserver

import (
	"bytes"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestBrokerDiagnostics(t *testing.T) {
	var buf bytes.Buffer
	out := logrus.New()
	out.SetOutput(&buf)
	l := &embeddedLogger{
		Entry:    out.WithField("component", "embedded-nats"),
		token:    "secret-value",
		failures: make(chan error, 1),
	}
	l.Noticef("notice %s", l.token)
	l.Warnf("warning %s", l.token)
	l.Errorf("error %s", l.token)
	l.Fatalf("failure %s", l.token)
	require.Len(t, l.failures, 1)
	require.Equal(t, 4, strings.Count(buf.String(), "component=embedded-nats"))
	require.NotContains(t, buf.String(), l.token)
	require.Contains(t, buf.String(), "[redacted]")
}
