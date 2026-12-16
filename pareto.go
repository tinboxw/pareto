// Package pareto initializes shared configuration and logging for services.
package pareto

import (
	"flag"
	"os"
	"strings"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box/env"
	"github.com/zourva/pareto/config"
	"github.com/zourva/pareto/logger"
)

var paretoLog = logrus.WithField("component", "pareto")

// Pareto holds the initialization options and configured logger.
type Pareto struct {
	layout        *env.WorkingDir
	logger        *logger.Logger
	disableFlags  bool
	disableLogger bool

	confFile string // root config file
	confData string // root config path

	confFileType config.FileType // root config file type
	confDataType config.DataType // root config data type

	defaults      ConfigDefaultsProvider
	normalize     ConfigNormalizer
	loggerCreator LoggerProvider
}

var pareto = New()

// New creates an environment with the default configuration callbacks.
func New() *Pareto {
	return &Pareto{defaults: DefaultConfig, normalize: DefaultNormalize}
}

// Config returns the process-wide configuration store.
func Config() *config.Store { return pareto.Config() }

// Config returns the process-wide configuration store.
func (p *Pareto) Config() *config.Store { return config.GetStore() }

// Logger returns the logger selected during setup.
func Logger() *logger.Logger { return pareto.Logger() }

// Logger returns the logger selected during setup.
func (p *Pareto) Logger() *logger.Logger { return p.logger }

// Configure startup diagnostics before reading the destination from the file.
func (p *Pareto) prepareLogger() {
	if !p.disableLogger && p.logger == nil {
		p.logger = logger.NewLogger(nil)
	}
}

// Setup parses enabled flags, changes the working directory, then loads configuration and logging.
func (p *Pareto) Setup() {
	p.prepareLogger()
	if !p.disableFlags {
		flag.Parse()
	}

	if err := os.Chdir(env.GetExecFilePath() + "/../"); err != nil {
		paretoLog.WithError(err).Fatal("working directory change failed")
	}

	p.loadConfig()
	if !p.disableLogger {
		p.logger = p.newLogger()
	}
}

func (p *Pareto) loadConfig() {
	cfg := config.New()
	p.defaults(cfg)

	if len(p.confFile) != 0 {
		if err := cfg.Load(p.confFile, p.confFileType, p.confDataType, p.confData); err != nil {
			paretoLog.WithField("stage", "load_config").Fatal("startup aborted")
		}
	}

	if p.normalize != nil {
		if err := p.normalize(cfg); err != nil {
			paretoLog.WithError(err).Fatal("configuration normalization failed")
		}
	}

	err := config.MergeStore(cfg)
	if err != nil {
		paretoLog.WithError(err).Fatal("configuration merge failed")
	}
}

func (p *Pareto) newLogger() *logger.Logger {
	if p.loggerCreator != nil {
		l := p.loggerCreator()
		if l == nil {
			paretoLog.Fatal("logger provider returned nil")
		}
		return l
	}
	var options logger.Options
	if err := config.UnmarshalKey("logger", &options); err != nil {
		paretoLog.WithError(err).Fatal("logger configuration failed")
	}
	return logger.NewLogger(&options)
}

// Option defines pareto initialization options.
type Option func(*Pareto)

// ConfigNormalizer validates and adjusts the loaded configuration before merging.
type ConfigNormalizer = func(v *config.Store) error

// ConfigDefaultsProvider sets initial values before file overrides.
type ConfigDefaultsProvider = func(v *config.Store)

// LoggerProvider creates the application logger.
type LoggerProvider = func() *logger.Logger

// DefaultNormalize bounds log retention and rotation settings.
func DefaultNormalize(v *config.Store) error {
	config.ClampDefault(v, "logger.maxSize", v.Int, 20, 100, 50)
	config.ClampDefault(v, "logger.maxAge", v.Int, 1, 30, 7)
	config.ClampDefault(v, "logger.maxBackups", v.Int, 0, 20, 3)

	return nil
}

// DefaultConfig sets the default service and logging options.
func DefaultConfig(v *config.Store) {
	v.SetDefault("service.name", "pareto")
	v.SetDefault("service.registry", "nats://127.0.0.1:4222")
	v.SetDefault("logger.verbosity", "")
	v.SetDefault("logger.logFileName", "stdout")
	v.SetDefault("logger.maxBackups", 3)
	v.SetDefault("logger.maxSize", 50)
	v.SetDefault("logger.maxAge", 7)
}

// DisableFlags disables flag.Parse.
func DisableFlags() Option {
	return func(p *Pareto) {
		p.disableFlags = true
	}
}

// DisableLogger skips logger creation during setup.
func DisableLogger() Option {
	return func(p *Pareto) {
		p.disableLogger = true
	}
}

// WithLogger sets the logger before setup.
func WithLogger(l *logger.Logger) Option {
	return func(p *Pareto) {
		p.logger = l
	}
}

// WithLoggerProvider selects a logger factory for setup.
func WithLoggerProvider(provider func() *logger.Logger) Option {
	return func(p *Pareto) {
		p.loggerCreator = provider
	}
}

// WithWorkingDirLayout records the application directory layout.
func WithWorkingDirLayout(wd *env.WorkingDir) Option {
	return func(p *Pareto) {
		p.layout = wd
	}
}

// WithWorkingDir records the application directory layout.
func WithWorkingDir(wd *env.WorkingDir) Option { return WithWorkingDirLayout(wd) }

// WithConfigStore selects the file and subtree to merge over defaults.
func WithConfigStore(file string, ft config.FileType, dt config.DataType, rootKeys ...string) Option {
	return func(p *Pareto) {
		p.confFile = file
		p.confDataType = dt
		p.confFileType = ft
		p.confData = strings.Join(rootKeys, ".")
	}
}

// WithConfigDefaultsProvider selects the callback that initializes an empty store.
func WithConfigDefaultsProvider(fn ConfigDefaultsProvider) Option {
	return func(p *Pareto) {
		p.defaults = fn
	}
}

// WithConfigNormalizer provides a config normalizer function
// which will be called when the config, if exists, is loaded.
func WithConfigNormalizer(fn ConfigNormalizer) Option {
	return func(p *Pareto) {
		p.normalize = fn
	}
}

// WithJsonConfParser loads the json config file and invokes the normalize function.
//
// Deprecated: Use WithConfigDefaultsProvider, WithConfigNormalizer and WithConfigStore.
func WithJsonConfParser(file string, obj any, normalize func(obj any) error) Option {
	return func(p *Pareto) {
		p.prepareLogger()
		err := config.LoadJsonConfig(file, obj)
		if err != nil {
			paretoLog.WithField("stage", "load_config").Fatal("startup aborted")
		}

		if normalize != nil {
			err = normalize(obj)
			if err != nil {
				paretoLog.WithError(err).Fatal("configuration normalization failed")
			}
		}
	}
}

// SetupWithOpts creates a pareto environment for an
// app with the given options.
func SetupWithOpts(options ...Option) {
	for _, fn := range options {
		fn(pareto)
	}

	pareto.Setup()

	paretoLog.Info("environment initialized")
}

// Teardown logs completion of application teardown.
func Teardown() {
	paretoLog.Info("environment stopped")
}
