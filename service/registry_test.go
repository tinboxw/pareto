package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/broker/natsserver"
)

func testRegistry(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	server, err := natsserver.Start(ctx, natsserver.Config{Port: -1, Token: "test"})
	require.NoError(t, err)
	t.Cleanup(server.Close)
	return "nats://test@" + server.Addr().String()
}

func TestMonitorConcurrent(t *testing.T) {
	addr := testRegistry(t)
	t.Cleanup(DisableMonitor)
	m := EnableMonitor(addr)
	require.NotNil(t, m)
	require.Nil(t, EnableMonitor(addr+"?timeout=3s"))
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if EnableMonitor(addr) != m || GetMonitor() != m {
				t.Error("duplicate monitor")
			}
		}()
	}
	wg.Wait()
	DisableMonitor()
	DisableMonitor()
	require.Nil(t, GetMonitor())
	require.Nil(t, m.registry.stop)
	require.False(t, m.registry.Ready())
	require.NotNil(t, EnableMonitor(addr))
}

func TestMonitorStartupFailure(t *testing.T) {
	require.Nil(t, EnableMonitor("nats://localhost?timeout=invalid"))
	require.Nil(t, GetMonitor())
}

func TestHeartbeat(t *testing.T) {
	manager := &RegistryManager{services: make(map[string]*registry)}
	m := &Monitor{registry: manager}
	status := Status{Name: "probe", State: Servicing, Ready: true, CheckInterval: 5, AllowFailures: 3,
		Metrics: map[string]any{"data": []any{"value"}}}
	manager.record(status)
	manager.record(status)
	now := manager.services[status.Name].seen
	require.Empty(t, manager.expire(now.Add(15*time.Second)))
	single := m.GetStatus(status.Name)
	require.Equal(t, status.Metrics, single.Metrics)
	single.Metrics.(map[string]any)["data"].([]any)[0] = "changed"
	require.Equal(t, status.Metrics, m.GetStatusList().Services[0].Metrics)
	require.Equal(t, status.Metrics, m.GetStatus(status.Name).Metrics)
	changes := manager.expire(now.Add(16 * time.Second))
	require.Len(t, changes, 1)
	require.Equal(t, Offline, changes[0].State)
	require.False(t, changes[0].Ready)
	require.Empty(t, manager.expire(now.Add(32*time.Second)))
	require.Zero(t, manager.Count())
	status.State = Stopped
	manager.record(status)
	require.False(t, manager.Registered(status.Name))
}

func TestOfflineRecovery(t *testing.T) {
	m := &RegistryManager{services: make(map[string]*registry)}
	status := Status{Name: "recovering", State: Servicing, Ready: true, CheckInterval: 1, AllowFailures: 2}
	m.record(status)
	first := m.services[status.Name].seen
	require.Len(t, m.expire(first.Add(3*time.Second)), 1)
	require.True(t, m.Registered(status.Name))
	restored := m.record(status)
	require.NotNil(t, restored)
	require.Equal(t, Servicing, restored.State)
	require.True(t, restored.Ready)
	require.Nil(t, m.record(status))
}

func TestRegistryConcurrentSnapshots(t *testing.T) {
	m := &RegistryManager{services: make(map[string]*registry)}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 250 {
				m.record(Status{Name: "test", State: Servicing, Ready: i%2 == 0, Metrics: map[string]any{"n": i}})
				m.expire(time.Now())
				_ = m.list(nil)
				_ = m.get("test")
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 1, m.Count())
}

func TestRegistryListIsolation(t *testing.T) {
	m := &RegistryManager{services: make(map[string]*registry)}
	require.Nil(t, m.list(nil).Services)
	for _, name := range []string{"a", "b"} {
		m.record(Status{Name: name, State: Servicing, Metrics: map[string]any{"values": []any{1}}})
	}
	require.Nil(t, m.list([]string{"absent"}).Services)
	list := m.list([]string{"b", "absent", "a", "b"}).Services
	require.Len(t, list, 3)
	require.Equal(t, "b", list[0].Name)
	require.Equal(t, "a", list[1].Name)
	require.Equal(t, "b", list[2].Name)
	list[0].Metrics.(map[string]any)["values"].([]any)[0] = 2
	require.Equal(t, 1, list[2].Metrics.(map[string]any)["values"].([]any)[0])
	require.Equal(t, list[2], m.get("b"))
}
