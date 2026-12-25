package service

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// Registrar publishes service heartbeats and queries the registry.
type Registrar interface {
	EnableStatusExport()
	ReportStatus()
	DisableStatusExport()
	QueryStatus(name string) *Status
	QueryStatusList(namesWhitelist []string) *StatusList
	StatusList() *StatusList
	Register() bool
	Unregister()
}

type registrar struct {
	service Service
	list    *StatusList

	mu               sync.Mutex
	stop             func()
	exported         bool
	sending, pending bool
	reports          sync.WaitGroup
}

// NewRegistrar binds a registrar to s.
func NewRegistrar(s Service) Registrar { return &registrar{service: s} }

// Wait for the active callback so no heartbeat can outlive shutdown.
func periodic(interval time.Duration, run func()) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				run()
			}
		}
	}()
	return func() { close(stop); <-done }
}

// Register loads a snapshot for recovery unless this service is the registry.
func (r *registrar) Register() bool {
	if r.service.Name() != Registry {
		r.list = r.queryStatusList(nil, true)
	}
	return true
}

// EnableStatusExport sends the first heartbeat before application startup.
func (r *registrar) EnableStatusExport() {
	interval := r.service.StatusConf().Interval
	if interval == 0 {
		return
	}
	r.mu.Lock()
	if r.stop != nil {
		r.mu.Unlock()
		return
	}
	r.exported = true
	r.stop = periodic(time.Duration(interval)*time.Second, r.ReportStatus)
	r.mu.Unlock()
	r.ReportStatus()
}

// ReportStatus serializes heartbeats and readiness changes. A custom
// MarshalStatus may call SetReady, so never hold mu across application code.
func (r *registrar) ReportStatus() {
	r.mu.Lock()
	if r.stop == nil {
		r.mu.Unlock()
		return
	}
	if r.sending {
		r.pending = true
		r.mu.Unlock()
		return
	}
	r.reports.Add(1)
	defer r.reports.Done()
	r.sending = true
	r.mu.Unlock()
	data := r.report()
	r.mu.Lock()
	for r.pending {
		r.pending = false
		r.mu.Unlock()
		if !r.current(data) {
			data = r.report()
		}
		r.mu.Lock()
	}
	r.sending = false
	r.mu.Unlock()
}

// A readiness change inside MarshalStatus may already be in this frame.
// Only inspect the frame if another report was requested during delivery.
func (r *registrar) current(data []byte) bool {
	var sent struct {
		State State
		Ready bool
	}
	return json.Unmarshal(data, &sent) == nil && sent.State == r.service.State() && sent.Ready == r.service.Ready()
}

// DisableStatusExport waits for both timer and change-triggered reports.
func (r *registrar) DisableStatusExport() {
	r.mu.Lock()
	stop := r.stop
	r.stop = nil
	r.mu.Unlock()
	if stop != nil {
		stop()
	}
	r.reports.Wait()
}

// Unregister sends the final state only for a service that started reporting.
// A failed registration must not remove another service with the same name.
func (r *registrar) Unregister() {
	r.mu.Lock()
	exported := r.exported
	r.exported = false
	r.mu.Unlock()
	if exported {
		r.report()
	}
}

func (r *registrar) report() []byte {
	data := r.service.MarshalStatus()
	if err := r.service.Notify(EndpointServiceStatus, data); err != nil {
		serviceLog.WithField("service", r.service.Name()).WithError(err).Warn("status report failed")
	}
	return data
}

// QueryStatus returns status of the given service and nil
// if the service of the given name does not exist.
func (r *registrar) QueryStatus(name string) *Status {
	client := r.service.RpcClient()
	rsp, err := client.Invoke(EndpointServiceInfo, QueryStatus, StatusQueryTimeout*time.Second, &QueryStatusReq{Name: name})
	if err != nil {
		serviceLog.WithField("service", name).WithError(err).Error("status query failed")
		return nil
	}

	var qsr QueryStatusRsp
	if err := rsp.GetObject(&qsr); err != nil {
		serviceLog.WithField("service", name).WithError(err).Error("status response decode failed")
		return nil
	}

	return qsr.Status
}

// QueryStatusList returns snapshots for known names, or all snapshots for an empty selection.
func (r *registrar) QueryStatusList(namesWhitelist []string) *StatusList {
	return r.queryStatusList(namesWhitelist, false)
}

func (r *registrar) queryStatusList(namesWhitelist []string, recovery bool) *StatusList {
	client := r.service.RpcClient()

	req := &QueryStatusListReq{Observed: append([]string(nil), namesWhitelist...)}

	rsp, err := client.Invoke(EndpointServiceInfo, QueryStatusList, StatusQueryTimeout*time.Second, req)
	if err != nil {
		entry := serviceLog.WithField("service", r.service.Name()).WithField("subject", EndpointServiceInfo)
		// The recovery snapshot is optional. Explicit queries still report a missing registry.
		if recovery && errors.Is(err, nats.ErrNoResponders) {
			entry.WithField("reason", "no_responders").Debug("registry snapshot unavailable")
		} else {
			entry.WithField("services", namesWhitelist).WithError(err).Warn("status list query failed")
		}
		return nil
	}

	var list QueryStatusListRsp
	if err := rsp.GetObject(&list); err != nil {
		serviceLog.WithField("services", namesWhitelist).WithError(err).Error("status list decode failed")
		return nil
	}

	return list.List
}

// StatusList returns the list captured during registration.
func (r *registrar) StatusList() *StatusList {
	return r.list
}
