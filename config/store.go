package config

import (
	"errors"
	"strings"

	"github.com/knadh/koanf/parsers/json"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
)

var configLog = logrus.WithField("component", "config")

// Flusher persists a flattened configuration subtree.
type Flusher = func(map[string]any) error

// Store merges configuration sources in a dot-delimited Koanf tree.
type Store struct {
	*koanf.Koanf

	flushers map[string]Flusher
}

// Option configures an existing Store.
type Option = func(s *Store)

func providerParser(f string, ft FileType, dt DataType) (koanf.Provider, koanf.Parser, error) {
	var provider koanf.Provider

	switch ft {
	case Text:
		provider = file.Provider(f)
	case Boltdb:
		provider = NewBoltdbProvider(f)
	default:
		return nil, nil, errors.New("invalid file type")
	}

	switch dt {
	case Yaml:
		return provider, yaml.Parser(), nil
	case Json:
		return provider, json.Parser(), nil
	default:
		return nil, nil, errors.New("invalid data type")
	}
}

// Load merges the subtree selected by rootKeys into the current store.
func (s *Store) Load(file string, ft FileType, dt DataType, rootKeys ...string) error {
	root := strings.Join(rootKeys, ".")

	provider, parser, err := providerParser(file, ft, dt)
	if err != nil {
		configLog.WithFields(logrus.Fields{"path": file, "format": dt, "backend": ft}).
			WithError(err).Error("invalid configuration source")
		return err
	}

	k := koanf.New(".")
	err = k.Load(provider, parser)
	if err != nil {
		configLog.WithField("path", file).WithError(err).Error("configuration read failed")
		return err
	}

	if len(root) != 0 {
		k = k.Cut(root)
	}

	err = s.Merge(k)
	if err != nil {
		configLog.WithField("path", file).WithError(err).Error("configuration merge failed")
		return err
	}

	configLog.WithField("path", file).Info("configuration loaded")
	return nil
}

// LoadJSON merges an in-memory snapshot without reopening the configuration source.
func (s *Store) LoadJSON(document []byte) error {
	return s.Koanf.Load(jsonDocument(document), nil)
}

type jsonDocument []byte

// ReadBytes returns the original JSON snapshot.
func (d jsonDocument) ReadBytes() ([]byte, error) { return d, nil }

// Read decodes the JSON snapshot into a configuration tree.
func (d jsonDocument) Read() (map[string]any, error) { return json.Parser().Unmarshal(d) }

// Flush passes a flattened subtree to its registered flusher.
func (s *Store) Flush(key string) error {
	if fn, ok := s.flushers[key]; ok {
		return fn(s.Cut(key).All())
	}

	return errors.New("flusher not found")
}

// MergeStore merges another store into the destination.
func (s *Store) MergeStore(store *Store) error {
	return s.Merge(store.Koanf)
}

// UnmarshalKey decodes the subtree at path into o.
func (s *Store) UnmarshalKey(path string, o any) error {
	return s.UnmarshalWithConf(path, o, koanf.UnmarshalConf{})
}

// SetDefault writes v to k. Apply defaults before loading overrides.
func (s *Store) SetDefault(k string, v any) {
	_ = s.Set(k, v)
}

// Int32 returns the value at the key as an int32.
func (s *Store) Int32(k string) int32 {
	return int32(s.Int64(k))
}

// Uint returns the value at the key as a uint.
func (s *Store) Uint(key string) uint {
	return uint(s.Int64(key))
}

// Uint16 returns the value at the key as a uint16.
func (s *Store) Uint16(key string) uint16 {
	return uint16(s.Int64(key))
}

// Uint32 returns the value at the key as a uint32.
func (s *Store) Uint32(key string) uint32 {
	return uint32(s.Int64(key))
}

// Uint64 returns the value at the key as a uint64.
func (s *Store) Uint64(key string) uint64 {
	return uint64(s.Int64(key))
}

var store = New()

// WithFlusher registers a callback for a nonempty path. The last valid registration wins.
func WithFlusher(subPath string, flusher Flusher) Option {
	return func(s *Store) {
		if len(subPath) != 0 && flusher != nil {
			if s.flushers == nil {
				s.flushers = make(map[string]Flusher)
			}
			s.flushers[subPath] = flusher
		}
	}
}

// New initializes a store and applies non-nil options in order.
func New(opts ...Option) *Store {
	s := &Store{Koanf: koanf.New(".")}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// GetStore returns the global store instance.
func GetStore() *Store {
	return store
}

// SubStore returns an independent configuration subtree from the global store.
func SubStore(path string) *Store {
	return &Store{Koanf: store.Cut(path)}
}

// MergeStore merges another store into the destination.
func MergeStore(s *Store) error {
	return GetStore().MergeStore(s)
}

// UnmarshalKey decodes the subtree at path into o.
func UnmarshalKey(path string, o any) error {
	return GetStore().Unmarshal(path, o)
}

// Getter reads a numeric value by key.
type Getter[T box.Number] func(string) T

// Clamp bounds the numeric value at key to [min, max].
func Clamp[T box.Number](v *Store, key string, f Getter[T], min, max T) {
	if min > max {
		return
	}

	val := f(key)
	box.Clamp(&val, min, max)
	_ = v.Set(key, val)
}

// ClampDefault sets out-of-range values to def.
func ClampDefault[T box.Number](v *Store, key string, f Getter[T], min, max, def T) {
	if min > max {
		return
	}

	val := f(key)
	box.ClampDefault(&val, min, max, def)
	_ = v.Set(key, val)
}

// String returns the value associated with the key as a string.
func String(key string) string { return store.String(key) }

// Bool returns the value associated with the key as a boolean.
func Bool(key string) bool { return store.Bool(key) }

// Int returns the value associated with the key as an integer.
func Int(key string) int { return store.Int(key) }

// Int32 returns the value associated with the key as an integer.
func Int32(key string) int32 { return store.Int32(key) }

// Int64 returns the value associated with the key as an integer.
func Int64(key string) int64 { return store.Int64(key) }

// Uint returns the value associated with the key as an unsigned integer.
func Uint(key string) uint { return store.Uint(key) }

// Uint16 returns the value associated with the key as an unsigned integer.
func Uint16(key string) uint16 { return store.Uint16(key) }

// Uint32 returns the value associated with the key as an unsigned integer.
func Uint32(key string) uint32 { return store.Uint32(key) }

// Uint64 returns the value associated with the key as an unsigned integer.
func Uint64(key string) uint64 { return store.Uint64(key) }

// Float64 returns the value associated with the key as a float64.
func Float64(key string) float64 { return store.Float64(key) }
