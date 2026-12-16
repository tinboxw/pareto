package config

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
)

// LoadJsonConfig reads file and decodes its JSON into obj.
func LoadJsonConfig(file string, obj any) error {
	ok, err := box.PathExists(file)
	if err != nil {
		return err
	}

	if !ok {
		configLog.WithField("path", file).Error("configuration file not found")
		return os.ErrNotExist
	}

	buf, err := os.ReadFile(file)
	if err != nil {
		configLog.WithField("path", file).WithError(err).Error("configuration read failed")
		return err
	}

	err = json.Unmarshal(buf, obj)
	if err != nil {
		configLog.WithField("path", file).WithError(err).Error("configuration decode failed")
		return err
	}

	return nil
}

// Kind identifies the format of a watched file.
type Kind int

// File kinds. The typed loader currently accepts JSON only.
const (
	JSON Kind = iota
	YAML
)

// String returns the format name.
func (k Kind) String() string {
	switch k {
	case JSON:
		return "JSON"
	case YAML:
		return "YAML"
	}
	return "unknown"
}

// File holds the last accepted contents of a watched file.
type File[T any] struct {
	FileName   string
	FileKind   Kind
	ModifyTime time.Time
	Content    T
}

// NewFile creates an uninitialized file watcher.
func NewFile[T any]() *File[T] {
	return &File[T]{}
}

// Init loads file and returns a pointer to its current contents.
func (f *File[T]) Init(file string, kind Kind) (*T, error) {
	modify, err := f.modifyTime(file)
	if err != nil {
		return nil, err
	}

	err = f.load(file, kind, &f.Content)
	if err != nil {
		return nil, err
	}

	f.FileName = file
	f.FileKind = kind
	f.ModifyTime = modify

	configLog.WithFields(logrus.Fields{"path": file, "format": kind}).Info("configuration loaded")
	return &f.Content, nil
}

// Listen polls until ctx is canceled. Rejected changes are retried on subsequent ticks.
func (f *File[T]) Listen(ctx context.Context, duration time.Duration, changed func(content *T) error) {
	ticker := time.NewTicker(duration)
	defer ticker.Stop()

	watch := configLog.WithField("path", f.FileName)
	watch.WithField("interval", duration).Info("configuration watch started")
	for {
		select {
		case <-ctx.Done():
			watch.Info("configuration watch stopped")
			return
		case <-ticker.C:
			f.reload(changed)
		}
	}
}

func (f *File[T]) load(file string, kind Kind, content *T) error {
	switch kind {
	case JSON:
		return LoadJsonConfig(file, content)
	case YAML:
		err := fmt.Errorf("not supported yaml file")
		configLog.WithField("path", file).WithError(err).Error("unsupported configuration format")
		return err
	}

	return nil
}

func (f *File[T]) modifyTime(file string) (time.Time, error) {
	info, err := os.Stat(file)
	if err != nil {
		configLog.WithField("path", file).WithError(err).Error("configuration stat failed")
		return time.Time{}, err
	}

	return info.ModTime(), nil
}

func (f *File[T]) reload(changed func(content *T) error) {
	file, kind := f.FileName, f.FileKind
	modify, err := f.modifyTime(file)
	if err != nil {
		return
	}

	var content T
	err = f.load(file, kind, &content)
	if err != nil {
		return
	}

	if reflect.DeepEqual(f.Content, content) {
		return
	}

	change := configLog.WithFields(logrus.Fields{"path": file, "modified_at": modify.Format(time.RFC3339Nano)})
	change.Info("configuration change detected")

	if err := changed(&content); err != nil {
		change.WithError(err).Warn("configuration update rejected")
		return
	}

	f.Content = content
	f.ModifyTime = modify
	change.Info("configuration update applied")
}
