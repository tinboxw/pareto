package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
	"github.com/zourva/pareto/endec/jsonrpc2"
	"github.com/zourva/pareto/ipc"
)

var serviceLog = logrus.WithField("component", "service")

// Service separates framework-managed lifecycle state from application readiness.
type Service interface {
	Messaging
	Name() string
	Messager() *ipc.Messager
	Registrar() Registrar
	Status() *Status
	StatusConf() *StatusConf
	MarshalStatus() []byte
	SetState(State)
	State() State
	SetReady(bool)
	Ready() bool
	Startup() bool
	Shutdown()
	AfterRegistered() error
	BeforeStarting()
	AfterStarting()
	CheckRecovery(*StatusList)
	BeforeStopping()
	AfterStopping()
	CloseMessaging()
}

// MetaService provides messaging and default lifecycle hooks for embedded services.
type MetaService struct {
	name, registry string
	enableTrace    bool
	conf           *StatusConf
	mu             sync.RWMutex
	status         Status
	invoker        *jsonrpc2.Client
	exposer        *jsonrpc2.Server
	messager       *ipc.Messager
	owned          bool
	run            lifecycle
	bindMu         sync.Mutex
	closed         bool
	bindings       []ipc.Unsubscribe
	handler        ipc.CalleeHandler
	registrar      Registrar
}

// Name returns the registered name.
func (s *MetaService) Name() string {
	return s.name
}

// Messager returns the event and RPC endpoint.
func (s *MetaService) Messager() *ipc.Messager {
	return s.messager
}

// Registrar returns the registration provider.
func (s *MetaService) Registrar() Registrar {
	return s.registrar
}

// RpcClient returns the JSON-RPC client.
func (s *MetaService) RpcClient() *jsonrpc2.Client {
	return s.invoker
}

// RpcServer returns the JSON-RPC server.
func (s *MetaService) RpcServer() *jsonrpc2.Server {
	return s.exposer
}

// Status returns a snapshot with independent JSON metrics.
func (s *MetaService) Status() *Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status.snapshot()
}

// StatusConf returns a copy of the heartbeat settings.
func (s *MetaService) StatusConf() *StatusConf {
	conf := *s.conf
	return &conf
}

// SetState updates lifecycle state and clears readiness on shutdown or loss of contact.
func (s *MetaService) SetState(state State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status.State = state
	if state == Stopping || state == Stopped || state == Offline {
		s.status.Ready = false
	}
}

// State returns the current lifecycle state.
func (s *MetaService) State() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status.State
}

// SetReady updates readiness unless the service is stopping or stopped.
func (s *MetaService) SetReady(ready bool) {
	s.mu.Lock()
	state := s.status.State
	ready = ready && state != Stopping && state != Stopped
	changed := s.status.Ready != ready
	s.status.Ready = ready
	s.mu.Unlock()

	// Startup publishes readiness together with the transition to Servicing.
	if changed && state == Servicing {
		s.registrar.ReportStatus()
	}
}

// Ready reports application readiness.
func (s *MetaService) Ready() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status.Ready
}

// SetMetrics validates and copies JSON metrics so callers may reuse their input.
func (s *MetaService) SetMetrics(value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var metrics any
	if err = decodeNumbers(raw, &metrics); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status.Metrics = metrics
	return nil
}

// MarshalStatus timestamps and encodes the current status.
func (s *MetaService) MarshalStatus() []byte {
	s.mu.Lock()
	s.status.Time = box.TimeNowMs()
	status := s.status
	s.mu.Unlock()
	// A startup hook may mark itself ready before the remaining hooks succeed.
	status.Ready = status.Ready && status.State == Servicing
	data, err := json.Marshal(status)
	if err != nil {
		serviceLog.WithField("service", s.name).WithError(err).Error("status encoding failed")
	}
	return data
}

// AfterRegistered binds the optional private request handler.
func (s *MetaService) AfterRegistered() error {
	if s.handler == nil {
		return nil
	}
	return s.ExposeMethod(EndpointServiceRRHandlePrefix+s.Name(), s.handler)
}

// Startup succeeds by default. Embedded services may override this hook.
func (s *MetaService) Startup() bool { return true }

// Shutdown is called between the two stop hooks.
func (s *MetaService) Shutdown() {}

// BeforeStarting runs immediately before Startup.
func (s *MetaService) BeforeStarting() {}

// AfterStarting runs after a successful Startup.
func (s *MetaService) AfterStarting() {}

// CheckRecovery receives the registry snapshot collected during registration.
func (s *MetaService) CheckRecovery(*StatusList) {}

// BeforeStopping runs after readiness is cleared.
func (s *MetaService) BeforeStopping() {}

// AfterStopping runs before the final status report.
func (s *MetaService) AfterStopping() {}

// CloseMessaging removes this service's bindings and releases only owned connections.
func (s *MetaService) CloseMessaging() {
	s.bindMu.Lock()
	if s.closed {
		s.bindMu.Unlock()
		return
	}
	s.closed = true
	bindings := s.bindings
	s.bindings = nil
	s.bindMu.Unlock()

	for _, cancel := range bindings {
		if err := cancel(); err != nil {
			serviceLog.WithField("service", s.name).WithError(err).Warn("binding removal failed")
		}
	}
	if s.owned {
		s.messager.Close()
	}
}

// Serialize registration with shutdown so no binding can escape cleanup.
func (s *MetaService) bind(register func() (ipc.Unsubscribe, error)) error {
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	if s.closed {
		return errors.New("service messaging closed")
	}
	cancel, err := register()
	if err != nil {
		return err
	}
	s.bindings = append(s.bindings, cancel)
	return nil
}

// Listen subscribes to a topic until this service closes its messaging.
func (s *MetaService) Listen(topic string, fn ipc.Handler) error {
	err := s.bind(func() (ipc.Unsubscribe, error) { return s.messager.Subscribe(topic, fn) })
	if err == nil && logrus.IsLevelEnabled(logrus.DebugLevel) {
		serviceLog.WithFields(logrus.Fields{"service": s.name, "topic": topic}).Debug("subscription established")
	}
	return err
}

// Notify publishes data on topic.
func (s *MetaService) Notify(topic string, data []byte) error {
	if s.enableTrace && logrus.IsLevelEnabled(logrus.TraceLevel) {
		serviceLog.WithFields(logrus.Fields{"service": s.name, "topic": topic}).Trace("publishing message")
	}
	return s.messager.Publish(topic, data)
}

// ExposeMethod registers a request handler.
func (s *MetaService) ExposeMethod(name string, fn ipc.CalleeHandler) error {
	err := s.bind(func() (ipc.Unsubscribe, error) { return s.messager.Bind(name, fn) })
	if err == nil && logrus.IsLevelEnabled(logrus.DebugLevel) {
		serviceLog.WithFields(logrus.Fields{"service": s.name, "method": name}).Debug("RPC method registered")
	}
	return err
}

// CallMethod invokes a method with the supplied timeout.
func (s *MetaService) CallMethod(name string, data []byte, to time.Duration) ([]byte, error) {
	if logrus.IsLevelEnabled(logrus.TraceLevel) {
		serviceLog.WithFields(logrus.Fields{"service": s.name, "method": name}).Trace("calling RPC method")
	}
	ctx, cancel := context.WithTimeout(context.Background(), to)
	defer cancel()
	return s.messager.Call(ctx, name, data)
}

// ForwardTo returns a forwarding function bound to target.
func (s *MetaService) ForwardTo(target string, to time.Duration) IngressPusher {
	return func(data []byte) ([]byte, error) { return s.CallMethod(target, data, to) }
}

// BindRelay registers the handler under the relay name.
func (s *MetaService) BindRelay(anchor string, handler RelayHandler) error {
	return s.ExposeMethod(anchor, handler)
}

// Watch forwards matching registry notifications using a copy of the whitelist.
func (s *MetaService) Watch(watch func(*Status), whitelist ...string) error {
	if watch == nil {
		return errors.New("missing status watcher")
	}
	names := slices.Clone(whitelist)
	return s.Listen(EndpointServiceNotice, func(data []byte) {
		var status Status
		if err := json.Unmarshal(data, &status); err != nil {
			serviceLog.WithField("service", s.name).WithError(err).Warn("invalid service notice")
			return
		}
		if slices.Contains(names, status.Name) {
			watch(&status)
		}
	})
}

// New constructs a service using the supplied descriptor and options.
func New(desc *Descriptor, opts ...Option) Service {
	s := NewMetaService(desc, opts...)
	if s == nil {
		return nil
	}
	return s
}

// NewMetaService initializes messaging and status without starting the service.
func NewMetaService(desc *Descriptor, opts ...Option) *MetaService {
	if desc == nil || desc.Name == "" || desc.Registry == "" {
		serviceLog.Error("service name and registry are required")
		return nil
	}
	s := &MetaService{
		name:     desc.Name,
		registry: desc.Registry,
		status:   Status{Name: desc.Name, Domain: desc.Domain, Time: box.TimeNowMs()},
	}
	for _, opt := range opts {
		opt(s)
	}
	conf := StatusConf{Interval: StatusReportInterval}
	if s.conf != nil {
		conf = *s.conf
	}
	if conf.Threshold == 0 {
		conf.Threshold = StatusLostThreshold
	}
	s.conf = &conf
	s.status.CheckInterval, s.status.AllowFailures = conf.Interval, conf.Threshold
	if s.messager == nil && !s.connect() {
		return nil
	}
	if s.registrar == nil {
		if s.messager.Bus == nil || (s.name != Registry && s.messager.RPC == nil) {
			serviceLog.WithField("service", s.name).Error("missing messaging transport for registration")
			return nil
		}
		s.registrar = NewRegistrar(s)
	}
	if s.handler != nil && s.messager.RPC == nil {
		serviceLog.WithField("service", s.name).Error("private handler requires RPC")
		return nil
	}
	s.invoker = jsonrpc2.NewClient(NewJsonRpcInvoker(s))
	s.exposer = jsonrpc2.NewServer(jsonrpc2.NewRouter(NewJsonRpcBinder(s)))
	return s
}

func (s *MetaService) connect() bool {
	m, err := ipc.NewMessager(&ipc.MessagerConf{
		BusConf: &ipc.BusConf{Name: s.name + "-bus", Type: ipc.InterProcBus, Broker: s.registry},
		RpcConf: &ipc.RPCConf{Name: s.name + "-rpc", Type: ipc.InterProcRpc, Broker: s.registry},
	})
	if err != nil {
		return false
	}
	s.messager = m
	s.owned = true
	return true
}
