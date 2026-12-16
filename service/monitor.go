package service

import "sync"

// Monitor reads snapshots from an embedded registry.
type Monitor struct{ registry *RegistryManager }

// GetStatus returns a private snapshot or nil for an unknown service.
func (m *Monitor) GetStatus(name string) *Status { return m.registry.get(name) }

// GetStatusList returns snapshots of all registered services.
func (m *Monitor) GetStatusList() StatusList { return m.registry.list(nil) }

// GetNotServicing lists missing or non-serving names in input order.
func (m *Monitor) GetNotServicing(filtered []string) []string {
	var result []string
	for _, name := range filtered {
		if s := m.GetStatus(name); s == nil || s.State != Servicing {
			result = append(result, name)
		}
	}
	return result
}

var monLock sync.Mutex
var monitor *Monitor

// NewMonitor creates a monitor without starting its registry.
func NewMonitor(address string) *Monitor {
	manager := NewRegistryManager(address)
	if manager == nil {
		return nil
	}
	return &Monitor{registry: manager}
}

// GetMonitor returns the active process-wide monitor, if any.
func GetMonitor() *Monitor {
	monLock.Lock()
	defer monLock.Unlock()
	return monitor
}

// EnableMonitor starts one shared registry. A different active address or failed startup returns nil.
func EnableMonitor(address string) *Monitor {
	monLock.Lock()
	defer monLock.Unlock()
	if monitor != nil {
		if monitor.registry.registry != address {
			registryLog.Warn("monitor already running at a different address")
			return nil
		}
		return monitor
	}
	m := NewMonitor(address)
	if m == nil || !Start(m.registry) {
		return nil
	}
	monitor = m
	return m
}

// DisableMonitor stops the shared registry, if running.
func DisableMonitor() {
	monLock.Lock()
	defer monLock.Unlock()
	if monitor != nil {
		Stop(monitor.registry)
		monitor = nil
	}
}
