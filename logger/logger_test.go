package logger

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"gopkg.in/natefinch/lumberjack.v2"
)

func standardLoggerForTest(t *testing.T) *logrus.Logger {
	t.Helper()
	l := logrus.StandardLogger()
	level, caller, output, formatter := l.GetLevel(), l.ReportCaller, l.Out, l.Formatter
	t.Cleanup(func() {
		l.SetLevel(level)
		l.SetReportCaller(caller)
		l.SetOutput(output)
		l.SetFormatter(formatter)
	})
	return l
}

func TestLoggerSettings(t *testing.T) {
	l := standardLoggerForTest(t)
	for _, tc := range []struct {
		options *Options
		out     *os.File
		level   logrus.Level
		caller  bool
	}{
		{&Options{Verbosity: "vvv", LogFileName: "stdout"}, os.Stdout, logrus.TraceLevel, true},
		{&Options{Verbosity: "vv", LogFileName: "stderr"}, os.Stderr, logrus.TraceLevel, false},
		{&Options{Verbosity: "v"}, os.Stderr, logrus.DebugLevel, false},
		{&Options{}, os.Stderr, logrus.InfoLevel, false},
		{nil, os.Stderr, logrus.DebugLevel, false},
	} {
		NewLogger(tc.options)
		require.Same(t, tc.out, l.Out)
		require.Equal(t, tc.level, l.GetLevel())
		require.Equal(t, tc.caller, l.ReportCaller)
	}

	var capture bytes.Buffer
	l.SetOutput(&capture)
	l.WithFields(logrus.Fields{
		"component": "test", "endpoint": "nats://private-user:private-password@host",
		"Token": "private-value", "clientKey": "private-pem", "PRIVATE_KEY": "private-text",
		"client-secret": "private-secret", "url": "mqtts://private-user:private-pass@localhost",
		"token": "private-token", "detail": "Authorization: Bearer private-value",
	}).WithError(errors.New("request failed?token=private-key")).Error("test error")
	require.NotContains(t, capture.String(), "private-")
	require.Contains(t, capture.String(), "component=test")

	path := filepath.Join(t.TempDir(), "app.log")
	NewLogger(&Options{LogFileName: path, MaxSize: 8, MaxAge: 2, MaxBackups: 3})
	writer := l.Out.(*lumberjack.Logger)
	require.Equal(t, 8, writer.MaxSize)
	require.Equal(t, 2, writer.MaxAge)
	require.Equal(t, 3, writer.MaxBackups)
	require.True(t, writer.Compress)
	l.Debug("filtered")
	l.WithField("component", "test").WithError(errors.New("first\nsecond")).Error("test failed")
	require.NoError(t, writer.Close())

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Regexp(t, `^time="\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}(Z|[+-]\d\d:\d\d)" level=error component=test msg="test failed" error="first\\nsecond"\n$`, string(data))
}

func TestTextFieldOrder(t *testing.T) {
	l := standardLoggerForTest(t)
	NewLogger(&Options{Verbosity: "vv"})
	var out bytes.Buffer
	l.SetOutput(&out)
	entry := l.WithTime(time.Date(2026, 12, 28, 6, 59, 55, 0, time.UTC))
	const prefix = `time="2026-12-28T06:59:55.000Z" level=`

	entry.WithFields(logrus.Fields{
		"component": "agent", "event": "message_forwarded", "route_id": "BusinessUp",
		"op": "mqtt_receive", "channel": "training", "payload_bytes": 358,
		"message_id": 42, "correlation_id": 41, "device_id": "car",
	}).Trace("message forwarded")
	require.Equal(t, prefix+"trace component=agent route_id=BusinessUp op=mqtt_receive channel=training "+
		`event=message_forwarded msg="message forwarded" payload_bytes=358 `+
		"message_id=42 correlation_id=41 device_id=car\n", out.String())

	out.Reset()
	entry.WithFields(logrus.Fields{
		"component": "accessor", "event": "device_renew_failed", "route_id": "DeviceRenew",
		"phase": "renew", "reason": "timeout", "session_id": 7, "device_id": "car",
		"zone": "west", "attempt": 2,
	}).WithError(errors.New("timed out")).Warn("renew failed")
	require.Equal(t, prefix+"warning component=accessor route_id=DeviceRenew phase=renew "+
		`event=device_renew_failed msg="renew failed" reason=timeout error="timed out" `+
		"session_id=7 device_id=car attempt=2 zone=west\n", out.String())

	out.Reset()
	entry.WithFields(logrus.Fields{
		"component": "agent", "event": "telemetry_summary", "route_id": "VehicleStatus",
		"interval": "30s", "success": 30, "failure": 0, "device_id": "car",
	}).Debug("agent telemetry summary")
	require.Equal(t, prefix+"debug component=agent route_id=VehicleStatus "+
		`event=telemetry_summary msg="agent telemetry summary" `+
		"interval=30s success=30 failure=0 device_id=car\n", out.String())
}
