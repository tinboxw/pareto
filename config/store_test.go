package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidator(t *testing.T) {
	s := New()
	path := filepath.Join(t.TempDir(), "test.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"pareto":{"root":{"key1":10,"key2":10.2,"key3":-3}}}`), 0600))
	require.NoError(t, s.Load(path, Text, Json, "pareto", "root"))

	Clamp(s, "key1", s.Int, 20, 30)
	Clamp(s, "key2", s.Float64, 5.0, 30)
	Clamp(s, "key3", s.Int, -5, 30)

	assert.Equal(t, 20, s.Int("key1"))
	assert.Equal(t, 10.2, s.Float64("key2"))
	assert.Equal(t, -3, s.Int("key3"))
}

func TestDefault(t *testing.T) {
	previous := store
	store = New()
	t.Cleanup(func() { store = previous })
	dir := t.TempDir()
	base, service := filepath.Join(dir, "base.json"), filepath.Join(dir, "service.json")
	require.NoError(t, os.WriteFile(base, []byte(`{"pareto":{"root":{"name":"xxx","keep":"KeepMe"}}}`), 0600))
	require.NoError(t, os.WriteFile(service, []byte(`{"service":{"name":"agent"}}`), 0600))

	require.NoError(t, GetStore().Load(base, Text, Json, "pareto", "root"))
	assert.Equal(t, "xxx", String("name"))
	require.NoError(t, GetStore().Load(service, Text, Json, "service"))
	assert.Equal(t, "agent", String("name"))
	assert.Equal(t, "KeepMe", String("keep"))
}

func TestStoreNumericGetters(t *testing.T) {
	previous := store
	store = New()
	t.Cleanup(func() { store = previous })
	require.NoError(t, store.Set("value", 11))
	require.NoError(t, store.Set("child.value", 22))
	local := New()
	require.NoError(t, local.Set("value", 33))

	check := func(s *Store, want int) {
		t.Helper()
		assert.Equal(t, int32(want), s.Int32("value"))
		assert.Equal(t, uint(want), s.Uint("value"))
		assert.Equal(t, uint16(want), s.Uint16("value"))
		assert.Equal(t, uint32(want), s.Uint32("value"))
		assert.Equal(t, uint64(want), s.Uint64("value"))
	}
	check(local, 33)
	check(SubStore("child"), 22)
	check(GetStore(), 11)
	assert.Equal(t, uint32(11), Uint32("value"))
}

func TestNewAppliesFlusherOptions(t *testing.T) {
	failed := errors.New("write failed")
	calls := 0
	s := New(
		nil,
		WithFlusher("app", func(map[string]any) error {
			t.Fatal("the last registration should win")
			return nil
		}),
		WithFlusher("app", func(values map[string]any) error {
			calls++
			assert.Equal(t, map[string]any{"server.port": 8080}, values)
			return failed
		}),
		WithFlusher("app", nil),
	)
	require.NoError(t, s.Set("app.server.port", 8080))
	require.NoError(t, s.Set("other", 1))
	require.ErrorIs(t, s.Flush("app"), failed)
	assert.Equal(t, 1, calls)
	assert.Error(t, s.Flush("other"))
	assert.Error(t, New().Flush("app"))
}

func TestBoltdb(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	doc := []byte(`{"records":[{"n":"0"},{"n":"1"}],"agent":{"courier":{"timeout":100}}}`)
	writeTestDB(t, path, doc)

	// Merging the updated subtree must preserve arrays in sibling branches.
	dbStore := New()
	require.NoError(t, dbStore.Load(path, Boltdb, Json))
	assert.Equal(t, 100, dbStore.Int("agent.courier.timeout"))
	sub := dbStore.Cut("agent")
	require.NoError(t, sub.Set("courier.timeout", 10))
	require.NoError(t, sub.Set("newlyadd", "added"))
	require.NoError(t, dbStore.MergeAt(sub, "agent"))
	assert.Equal(t, 10, dbStore.Int("agent.courier.timeout"))
	assert.Equal(t, "added", dbStore.String("agent.newlyadd"))
	assert.Equal(t, []any{map[string]any{"n": "0"}, map[string]any{"n": "1"}}, dbStore.Get("records"))
}

func TestSubStoreFlusher(t *testing.T) {
	child := SubStore("child")
	require.NoError(t, child.Set("app.port", 8080))
	var saved map[string]any
	WithFlusher("app", func(fields map[string]any) error { saved = fields; return nil })(child)
	require.NoError(t, child.Flush("app"))
	require.Equal(t, map[string]any{"port": 8080}, saved)
}
