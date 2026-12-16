package service

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/ipc"
)

// Business services such as DTU own their Close method.
type deviceService struct{ *MetaService }

func (*deviceService) Close() error { return nil }

var _ Service = (*deviceService)(nil)

func TestNewMetaService(t *testing.T) {
	require.True(t, New(&Descriptor{}) == nil, "New must not wrap a nil *MetaService")
	require.Nil(t, NewMetaService(&Descriptor{}))
	require.Nil(t, NewMetaService(&Descriptor{Name: "test"}))
	s := NewMetaService(&Descriptor{Name: "test", Registry: testRegistry(t)})
	require.NotNil(t, s)
	t.Cleanup(s.CloseMessaging)
	require.Equal(t, "test", s.Name())
}

func TestWatch(t *testing.T) {
	addr := testRegistry(t)
	m := EnableMonitor(addr)
	require.NotNil(t, m)
	t.Cleanup(DisableMonitor)
	watcher := NewMetaService(&Descriptor{Name: "watcher", Registry: addr})
	require.NotNil(t, watcher)
	t.Cleanup(watcher.CloseMessaging)
	seen := make(chan *Status, 12)
	require.NoError(t, watcher.Watch(func(s *Status) { seen <- s }, "watched"))
	require.NoError(t, watcher.Messager().Bus.(*ipc.NatsBus).Flush())
	s := NewMetaService(&Descriptor{Name: "watched", Registry: addr},
		WithStatusConfig(&StatusConf{Interval: 60}))
	require.NotNil(t, s)
	require.NoError(t, s.SetMetrics(map[string]any{"ok": true, "id": uint64(9007199254740993)}))
	require.True(t, Start(s))
	t.Cleanup(func() {
		if s.State() != Stopped {
			Stop(s)
		}
	})
	require.False(t, s.Ready())
	expect := func(state State, ready bool) {
		t.Helper()
		select {
		case got := <-seen:
			require.Equal(t, state, got.State)
			require.Equal(t, ready, got.Ready)
		case <-time.After(2 * time.Second):
			t.Fatalf("missing %s notice (ready=%v)", state, ready)
		}
	}
	expect(Starting, false)
	expect(Servicing, false)
	got := watcher.Registrar().QueryStatus("watched")
	require.Equal(t, m.GetStatus("watched"), got)
	require.Equal(t, json.Number("9007199254740993"), got.Metrics.(map[string]any)["id"])
	list := watcher.Registrar().QueryStatusList([]string{"watched"})
	require.NotNil(t, list)
	require.Equal(t, []*Status{m.GetStatus("watched")}, list.Services)
	s.SetReady(true)
	expect(Servicing, true)
	s.SetReady(true)
	s.SetReady(false)
	expect(Servicing, false)
	s.SetReady(true)
	expect(Servicing, true)
	Stop(s)
	expect(Stopping, false)
	expect(Stopped, false)
	require.False(t, s.Ready())
	require.Eventually(t, func() bool { return m.GetStatus("watched") == nil }, time.Second, 10*time.Millisecond)
}

type failedService struct{ *MetaService }

func (s *failedService) Startup() bool { s.SetReady(true); return false }

func TestFailedStartupReleasesConnections(t *testing.T) {
	s := &failedService{NewMetaService(&Descriptor{Name: "probe", Registry: testRegistry(t)})}
	require.False(t, Start(s))
	require.False(t, s.Ready())
	require.Equal(t, Stopped, s.State())
	require.True(t, s.Messager().Bus.(*ipc.NatsBus).IsClosed())
	require.True(t, s.Messager().RPC.(*ipc.NatsRPC).IsClosed())
}
