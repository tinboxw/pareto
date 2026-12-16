package service

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/endec/jsonrpc2"
)

var registryLog = logrus.WithField("component", "registry")

// Use local receipt time to avoid clock skew between machines.
type registry struct {
	status    Status
	seen      time.Time
	interval  time.Duration
	threshold uint32
}

func (r *registry) update(s Status, now time.Time) {
	if s.CheckInterval != 0 {
		r.interval = time.Duration(s.CheckInterval) * time.Second
	}
	if s.AllowFailures != 0 {
		r.threshold = s.AllowFailures
	}
	s.Time = uint64(now.UnixMilli())
	r.status = s
	r.seen = now
}

// RegistryManager tracks the most recent heartbeat from each service.
type RegistryManager struct {
	*MetaService
	mu       sync.RWMutex
	services map[string]*registry
	duration time.Duration
	stop     func()
}

// Startup binds queries and heartbeats before enabling expiry checks.
func (s *RegistryManager) Startup() bool {
	s.RpcServer().Router().AddChannel(EndpointServiceInfo, map[string]jsonrpc2.Handler{
		QueryStatus:     s.handleQueryStatus,
		QueryStatusList: s.handleQueryStatusList,
	})
	if err := s.RpcServer().Serve(); err != nil {
		registryLog.WithError(err).Error("registry RPC startup failed")
		return false
	}
	if err := s.Listen(EndpointServiceStatus, s.handleStatus); err != nil {
		registryLog.WithField("subject", EndpointServiceStatus).WithError(err).Error("status subscription failed")
		return false
	}
	s.stop = periodic(s.duration, s.checkTimeout)
	s.SetReady(true)
	registryLog.WithField("interval", s.duration).Info("registry started")
	return true
}

// Shutdown waits for the current expiry check to finish.
func (s *RegistryManager) Shutdown() {
	if s.stop != nil {
		s.stop()
		s.stop = nil
		registryLog.Info("registry stopped")
	}
}

// Registered reports whether a record exists, including offline records.
func (s *RegistryManager) Registered(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.services[name] != nil
}

// Count returns the number of retained records.
func (s *RegistryManager) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.services)
}

func (s *RegistryManager) get(name string) *Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if r := s.services[name]; r != nil {
		return r.status.snapshot()
	}
	return nil
}

func (s *RegistryManager) list(names []string) StatusList {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out StatusList
	if len(s.services) == 0 {
		return out
	}
	if len(names) == 0 {
		out.Services = make([]*Status, 0, len(s.services))
		for _, r := range s.services {
			out.Services = append(out.Services, r.status.snapshot())
		}
		return out
	}
	for _, name := range names {
		r := s.services[name]
		if r == nil {
			continue
		}
		// Preserve nil for no matches and bound allocation for sparse filters.
		if out.Services == nil {
			out.Services = make([]*Status, 0, min(len(names), len(s.services)))
		}
		out.Services = append(out.Services, r.status.snapshot())
	}
	return out
}

func (s *RegistryManager) handleStatus(data []byte) {
	var status Status
	if err := json.Unmarshal(data, &status); err != nil || status.Name == "" || status.State < Offline || status.State > Stopped {
		entry := registryLog.WithField("subject", EndpointServiceStatus)
		if err != nil {
			entry = entry.WithError(err)
		}
		entry.Warn("invalid service status")
		return
	}
	if changed := s.record(status); changed != nil {
		s.notifyWatched(changed)
	}
}

// Publish after unlocking. Subscribers may synchronously query this registry.
func (s *RegistryManager) record(status Status) *Status {
	s.mu.Lock()
	r := s.services[status.Name]
	created := r == nil
	if created {
		if status.State == Stopped {
			s.mu.Unlock()
			return nil
		}
		r = &registry{interval: StatusReportInterval * time.Second, threshold: StatusLostThreshold}
		s.services[status.Name] = r
	}
	previous, ready := r.status.State, r.status.Ready
	changed := previous != status.State || ready != status.Ready
	r.update(status, time.Now())
	if status.State == Stopped {
		delete(s.services, status.Name)
	}
	status = r.status
	s.mu.Unlock()

	if created || changed {
		entry := registryLog.WithFields(logrus.Fields{"service": status.Name, "state": status.State, "ready": status.Ready})
		switch {
		case created:
			entry.Info("service registered")
		case status.State == Stopped:
			entry.Info("service unregistered")
		default:
			entry.WithFields(logrus.Fields{"previous_state": previous, "previous_ready": ready}).Info("service status changed")
		}
	}
	if !changed {
		return nil
	}
	return status.snapshot()
}

func (s *RegistryManager) notifyWatched(status *Status) {
	data, err := json.Marshal(status)
	if err == nil {
		err = s.Notify(EndpointServiceNotice, data)
	}
	if err != nil {
		registryLog.WithField("service", status.Name).WithError(err).Warn("status change publication failed")
	}
}

func (s *RegistryManager) handleQueryStatus(req *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
	var query QueryStatusReq
	if err := req.GetObject(&query); err != nil {
		return jsonrpc2.NewErrorResponseWithCodeOnly(jsonrpc2.ErrServerInvalidParameters)
	}
	status := s.get(query.Name)
	if status == nil {
		return jsonrpc2.NewErrorResponse(jsonrpc2.ErrServerInvalid, "service name does not exist")
	}
	return jsonrpc2.NewResponse(req, &QueryStatusRsp{Status: status})
}

func (s *RegistryManager) handleQueryStatusList(req *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
	var query QueryStatusListReq
	if err := req.GetObject(&query); err != nil {
		return jsonrpc2.NewErrorResponseWithCodeOnly(jsonrpc2.ErrServerInvalidParameters)
	}
	list := s.list(query.Observed)
	return jsonrpc2.NewResponse(req, &QueryStatusListRsp{List: &list})
}

func (s *RegistryManager) checkTimeout() {
	for _, status := range s.expire(time.Now()) {
		registryLog.WithField("service", status.Name).Warn("service heartbeat timed out")
		s.notifyWatched(status)
	}
}

func (s *RegistryManager) expire(now time.Time) []*Status {
	s.mu.Lock()
	var changes []*Status
	var removed []string
	for name, r := range s.services {
		elapsed := now.Sub(r.seen)
		if r.status.State == Offline {
			if elapsed > r.interval*ReviveWaitThreshold {
				delete(s.services, name)
				removed = append(removed, name)
			}
			continue
		}
		// Divide before comparing to avoid overflow in interval times threshold.
		if elapsed <= 0 || (elapsed-time.Nanosecond)/r.interval < time.Duration(r.threshold) {
			continue
		}
		r.status.State = Offline
		r.status.Ready = false
		r.status.Time = uint64(now.UnixMilli())
		r.seen = now
		changes = append(changes, r.status.snapshot())
	}
	s.mu.Unlock()
	for _, name := range removed {
		registryLog.WithField("service", name).Info("offline service removed")
	}
	return changes
}

// RegistryOption customizes a registry before startup.
type RegistryOption func(*RegistryManager)

// WithTimeoutCheckDuration sets the interval between expiry checks.
func WithTimeoutCheckDuration(d time.Duration) RegistryOption {
	return func(m *RegistryManager) { m.duration = d }
}

// NewRegistryManager creates a registry, returning nil on invalid timing or connection failure.
func NewRegistryManager(address string, opts ...RegistryOption) *RegistryManager {
	s := &RegistryManager{services: make(map[string]*registry), duration: StatusCheckInterval * time.Second}
	for _, opt := range opts {
		opt(s)
	}
	if s.duration <= 0 {
		registryLog.WithField("interval", s.duration).Error("invalid registry check interval")
		return nil
	}
	s.MetaService = NewMetaService(&Descriptor{Name: Registry, Registry: address})
	if s.MetaService == nil {
		return nil
	}
	registryLog.Info("registry created")
	return s
}
