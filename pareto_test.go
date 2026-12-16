package pareto

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/box"
	"github.com/zourva/pareto/box/env"
	"github.com/zourva/pareto/config"
	"github.com/zourva/pareto/logger"
)

// Restore the working directory and global options after each setup.
func testEnvironment(t *testing.T) {
	t.Helper()
	cwd, err := os.Getwd()
	require.NoError(t, err)
	previous := pareto
	pareto = New()
	t.Cleanup(func() { pareto = previous; require.NoError(t, os.Chdir(cwd)) })
}

func testConfig(t *testing.T) Option {
	file := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(file, []byte(`{"service":{"name":"test"}}`), 0600))
	return WithConfigStore(file, config.Text, config.Json)
}

func TestWithConfigStore(t *testing.T) {
	testEnvironment(t)
	SetupWithOpts(testConfig(t))
	assert.Equal(t, "test", Config().String("service.name"))
	assert.Equal(t, log.InfoLevel, log.GetLevel())
	assert.Same(t, os.Stdout, log.StandardLogger().Out)
	Teardown()
}

func TestSetupWithOpts(t *testing.T) {
	testEnvironment(t)
	options := []Option{
		WithLogger(
			logger.NewLogger(&logger.Options{
				Verbosity:   "vv",
				LogFileName: env.GetExecFilePath() + "/../log/22.log",
			}),
		),
		WithWorkingDir(
			env.NewWorkingDir(true,
				[]*env.DirInfo{
					{Name: "bin", Mode: 0755},
					{Name: "etc", Mode: 0755},
					{Name: "lib", Mode: 0755},
					{Name: "log", Mode: 0755},
					{Name: "data", Mode: 0755},
					{Name: "installer", Mode: 0755},
				}),
		),
	}

	SetupWithOpts(options...)
	Teardown()
}

func TestSetupWithOptsNew(t *testing.T) {
	testEnvironment(t)
	options := []Option{
		WithWorkingDir(
			env.NewWorkingDir(true,
				[]*env.DirInfo{
					{Name: "bin", Mode: 0755},
					{Name: "etc", Mode: 0755},
					{Name: "lib", Mode: 0755},
					{Name: "log", Mode: 0755},
					{Name: "data", Mode: 0755},
				}),
		),
		WithConfigNormalizer(func(v *config.Store) error {
			return nil
		}),
		testConfig(t),
	}

	SetupWithOpts(options...)

	Teardown()
}

func TestWithJsonConfParser(t *testing.T) {
	testEnvironment(t)

	file := filepath.Join(t.TempDir(), "test.json")
	type testConf struct {
		Field1 string  `json:"field1,omitempty"`
		Field2 int     `json:"field2,omitempty"`
		Field3 float64 `json:"field3,omitempty"`
		Field4 int64   `json:"field4,omitempty"`
		Field5 int     `json:"field5,omitempty"`
	}

	// gen config
	src := testConf{
		Field1: "field1:string",
		Field2: 2,
		Field3: 3.1,
		Field4: 4,
		Field5: 22,
	}
	data, err := json.Marshal(&src)
	assert.Nil(t, err)
	err = os.WriteFile(file, data, 0600)
	assert.Nil(t, err)

	var tc testConf

	SetupWithOpts(WithJsonConfParser(file, &tc, func(obj any) error {
		o := obj.(*testConf)
		o.Field5 = 888
		return nil
	}))

	assert.Equal(t, src.Field1, tc.Field1)
	assert.Equal(t, src.Field2, tc.Field2)
	assert.Equal(t, src.Field3, tc.Field3)
	assert.Equal(t, src.Field4, tc.Field4)
	assert.Equal(t, 888, tc.Field5)
}

func TestWithLoggerProvider(t *testing.T) {
	testEnvironment(t)
	SetupWithOpts(WithLoggerProvider(func() *logger.Logger {
		return logger.NewLogger(&logger.Options{
			Verbosity:   "vv",
			LogFileName: env.GetExecFilePath() + "/../log/33.log",
		})
	}))

	assert.NotNil(t, pareto.logger)
}

func TestWithLoggerProvider2(t *testing.T) {
	testEnvironment(t)

	file := filepath.Join(t.TempDir(), "test.json")
	type testConf struct {
		Field1     string  `json:"field1,omitempty"`
		Field2     int     `json:"field2,omitempty"`
		Field3     float64 `json:"field3,omitempty"`
		Field4     int64   `json:"field4,omitempty"`
		Field5     int     `json:"field5,omitempty"`
		LoggerFile string  `json:"loggerFile,omitempty"`
	}

	// gen config
	src := testConf{
		Field1:     "field1:string",
		Field2:     2,
		Field3:     3.1,
		Field4:     4,
		Field5:     22,
		LoggerFile: "test.log",
	}
	data, err := json.Marshal(&src)
	assert.Nil(t, err)
	err = os.WriteFile(file, data, 0600)
	assert.Nil(t, err)

	var tc testConf
	SetupWithOpts(
		WithJsonConfParser(file, &tc, nil),
		WithLoggerProvider(func() *logger.Logger {
			return logger.NewLogger(&logger.Options{
				Verbosity:   "vv",
				LogFileName: env.GetExecFilePath() + "/../log/" + tc.LoggerFile,
			})
		}))
	log.Info("this is a test log line...")

	ok, err := box.PathExists(env.GetExecFilePath() + "/../log/" + tc.LoggerFile)
	assert.Nil(t, err)
	assert.Equal(t, true, ok)
}
