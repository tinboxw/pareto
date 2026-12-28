// Package logger configures process-wide Logrus output and file rotation.
package logger

import (
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	log "github.com/sirupsen/logrus"
	"gopkg.in/natefinch/lumberjack.v2"
)

// Options controls verbosity, output and rotation.
type Options struct {
	// "v", "vv", or "vvv"
	Verbosity string `json:"verbosity,omitempty" yaml:"verbosity"`

	// Use stdout, stderr (default), or a rotating file path.
	LogFileName string `json:"logFileName,omitempty" yaml:"logFileName"`

	MaxSize    int `json:"maxSize,omitempty" yaml:"maxSize"` // Rotation threshold in MB.
	MaxAge     int `json:"maxAge,omitempty" yaml:"maxAge"`   // Retention in days.
	MaxBackups int `json:"maxBackups,omitempty" yaml:"maxBackups"`
}

// Logger holds the options installed on the shared logger.
type Logger struct {
	options *Options
}

// NewLogger configures Logrus. Nil options select debug output on stderr.
func NewLogger(opt *Options) *Logger {
	if opt == nil {
		opt = &Options{Verbosity: "v", LogFileName: "stderr"}
	}
	l := &Logger{options: opt}
	l.setup()

	return l
}

func (l *Logger) setup() {
	level := log.InfoLevel
	v := l.options.Verbosity
	caller := strings.Contains(v, "vvv")
	switch {
	case v == "v":
		level = log.DebugLevel
	case v == "vv" || caller:
		level = log.TraceLevel
	}
	log.SetLevel(level)
	log.SetReportCaller(caller)
	log.SetFormatter(&textFormatter{log.TextFormatter{
		DisableColors:   true,
		TimestampFormat: "2006-01-02T15:04:05.000Z07:00",
		SortingFunc:     sortTextFields,
	}})

	switch l.options.LogFileName {
	case "stdout":
		log.SetOutput(os.Stdout)
	case "", "stderr":
		log.SetOutput(os.Stderr)
	default:
		log.SetOutput(&lumberjack.Logger{
			Filename:   l.options.LogFileName,
			MaxSize:    l.options.MaxSize,
			MaxAge:     l.options.MaxAge,
			MaxBackups: l.options.MaxBackups,
			Compress:   true,
		})
	}
}

// Keep routing and results ahead of long identifiers. Logrus includes its
// built-in fields in the key list when colors are disabled.
func sortTextFields(keys []string) {
	for _, key := range [...]string{
		"time", "level", "component", "route_id", "op", "channel", "phase", "event", "msg",
		"interval", "success", "failure", "payload_bytes", "reason", "error",
		"message_id", "correlation_id", "session_id", "device_id",
	} {
		if i := slices.Index(keys, key); i >= 0 {
			keys[0], keys[i] = keys[i], keys[0]
			keys = keys[1:]
		}
	}
	slices.Sort(keys)
}

// External errors and broker diagnostics can include credentials even when
// callers log only metadata. Drop the whole field instead of parsing its value.
var credential = regexp.MustCompile(`(?i)://[^/\s]+@|-----BEGIN [^-]*PRIVATE KEY|bearer\s+|(?:password|token|secret|authorization|(?:client|private)[_-]?key)["']?\s*[:=]`)

type textFormatter struct{ log.TextFormatter }

func (f *textFormatter) Format(entry *log.Entry) ([]byte, error) {
	var safe log.Fields
	for key, value := range entry.Data {
		switch strings.ToLower(key) {
		case "password", "token", "authorization", "secret",
			"private_key", "privatekey", "private-key", "client_key", "clientkey", "client-key",
			"access_token", "accesstoken", "access-token", "client_secret", "clientsecret", "client-secret":
		case "error", "detail", "endpoint", "stderr", "url", "broker":
			if !credential.MatchString(fmt.Sprint(value)) {
				continue
			}
		default:
			continue
		}
		if safe == nil {
			safe = maps.Clone(entry.Data)
		}
		safe[key] = "[redacted]"
	}
	if safe != nil {
		copy := *entry
		copy.Data = safe
		entry = &copy
	}
	return f.TextFormatter.Format(entry)
}
