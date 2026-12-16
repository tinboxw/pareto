// Package natsserver starts a loopback NATS server inside an application.
package natsserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/nats-io/nats-server/v2/server"
	log "github.com/sirupsen/logrus"
)

// Config specifies loopback ports and a required client token. Port -1 selects a free port.
type Config struct {
	Port        int
	MonitorPort int
	Token       string
}

// Server owns the embedded broker and its listeners.
type Server struct {
	broker *server.Server
	once   sync.Once
}

// Start waits for the client listener to become ready. The context bounds
// startup. The caller closes the returned server when it is no longer needed.
func Start(ctx context.Context, cfg Config) (*Server, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Token == "" {
		return nil, errors.New("embedded NATS requires an authorization token")
	}
	if cfg.Port < -1 || cfg.Port > 65535 || cfg.MonitorPort < 0 || cfg.MonitorPort > 65535 {
		return nil, errors.New("invalid embedded NATS port")
	}
	engine, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: cfg.Port,
		HTTPHost: "127.0.0.1", HTTPPort: cfg.MonitorPort,
		Authorization: cfg.Token, NoSigs: true,
	})
	if err != nil {
		return nil, err
	}
	failures := make(chan error, 1)
	engine.SetLogger(&embeddedLogger{
		Entry:    log.WithField("component", "embedded-nats"),
		failures: failures,
		token:    cfg.Token,
	}, false, false)
	// Start reports listener errors through Fatalf. Wait for it to return before closing.
	instance := &Server{broker: engine}
	started := make(chan struct{})
	go func() { engine.Start(); close(started) }()
	select {
	case <-ctx.Done():
		go func() { <-started; instance.Close() }()
		return nil, ctx.Err()
	case <-started:
	}
	select {
	case err := <-failures:
		instance.Close()
		return nil, err
	default:
	}
	if err := ctx.Err(); err != nil {
		instance.Close()
		return nil, err
	}
	if engine.Addr() == nil {
		instance.Close()
		return nil, errors.New("embedded NATS failed to listen")
	}
	return instance, nil
}

// Addr returns the bound NATS client address.
func (s *Server) Addr() net.Addr {
	return s.broker.Addr()
}

// Close waits for shutdown and can be called more than once.
func (s *Server) Close() {
	s.once.Do(func() {
		s.broker.Shutdown()
		s.broker.WaitForShutdown()
	})
}

type embeddedLogger struct {
	*log.Entry
	failures chan<- error
	token    string
}

// The broker supplies free-form text. Keep it separate from the event name.
func (l *embeddedLogger) detail(format string, args []any) string {
	message := fmt.Sprintf(format, args...)
	if l.token != "" {
		message = strings.ReplaceAll(message, l.token, "[redacted]")
	}
	return message
}

func (l *embeddedLogger) write(level log.Level, format string, args []any) {
	if l.Logger.IsLevelEnabled(level) {
		l.WithField("detail", l.detail(format, args)).Log(level, "broker event")
	}
}

// Noticef records a broker notice.
func (l *embeddedLogger) Noticef(format string, args ...any) { l.write(log.InfoLevel, format, args) }

// Warnf records a broker warning.
func (l *embeddedLogger) Warnf(format string, args ...any) { l.write(log.WarnLevel, format, args) }

// Errorf records a broker error.
func (l *embeddedLogger) Errorf(format string, args ...any) { l.write(log.ErrorLevel, format, args) }

// Debugf records a broker debug message.
func (l *embeddedLogger) Debugf(format string, args ...any) { l.write(log.DebugLevel, format, args) }

// Tracef records a broker trace message.
func (l *embeddedLogger) Tracef(format string, args ...any) { l.write(log.TraceLevel, format, args) }

// Fatalf reports a broker failure without exiting the host process.
func (l *embeddedLogger) Fatalf(format string, args ...interface{}) {
	err := fmt.Errorf(format, args...)
	l.WithField("error", l.detail(format, args)).Error("broker failure")
	select {
	case l.failures <- err:
	default:
	}
}
