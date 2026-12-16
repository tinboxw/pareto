package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadJsonConfig(t *testing.T) {
	file := filepath.Join(t.TempDir(), "test.json")
	type testConf struct {
		Field1 string  `json:"field1,omitempty"`
		Field2 int     `json:"field2,omitempty"`
		Field3 float64 `json:"field3,omitempty"`
		Field4 int64   `json:"field4,omitempty"`
	}

	src := testConf{
		Field1: "field1:string",
		Field2: 2,
		Field3: 3.1,
		Field4: 4,
	}
	data, err := json.MarshalIndent(&src, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0600))

	var tc testConf
	require.NoError(t, LoadJsonConfig(file, &tc))
	assert.Equal(t, src, tc)
}

func TestFileReloadRetriesRejectedChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value.json")
	require.NoError(t, os.WriteFile(path, []byte("1"), 0600))
	f := NewFile[int]()
	_, err := f.Init(path, JSON)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte("2"), 0600))
	f.reload(func(*int) error { return errors.New("rejected") })
	require.Equal(t, 1, f.Content)
	f.reload(func(*int) error { return nil })
	require.Equal(t, 2, f.Content)
	f.reload(func(*int) error { t.Fatal("identical value was applied twice"); return nil })
}
