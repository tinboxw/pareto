package logger

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"gopkg.in/natefinch/lumberjack.v2"
)

func TestLoggerSettings(t *testing.T) {
	l := logrus.StandardLogger()
	level, caller, output, formatter := l.GetLevel(), l.ReportCaller, l.Out, l.Formatter
	t.Cleanup(func() {
		l.SetLevel(level)
		l.SetReportCaller(caller)
		l.SetOutput(output)
		l.SetFormatter(formatter)
	})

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
	require.Regexp(t, `^time="\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}(Z|[+-]\d\d:\d\d)" level=error msg="test failed" component=test error="first\\nsecond"\n$`, string(data))
}
