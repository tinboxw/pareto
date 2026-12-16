package service

import "github.com/zourva/pareto/ipc"

// Option configures a service before connections are opened.
type Option func(s *MetaService)

// WithMessager borrows m. The caller remains responsible for closing it.
func WithMessager(m *ipc.Messager) Option {
	return func(s *MetaService) {
		s.messager = m
	}
}

// WithRegistrar sets the service registration provider.
func WithRegistrar(reg Registrar) Option {
	return func(s *MetaService) {
		s.registrar = reg
	}
}

// EnableTrace controls trace logging of outbound notifications.
func EnableTrace(on bool) Option {
	return func(s *MetaService) {
		s.enableTrace = on
	}
}

// WithPrivateChannelHandler provides an RR handler for endpoint
// bound on /registry-center/service/handle/{service-name}.
func WithPrivateChannelHandler(handler ipc.CalleeHandler) Option {
	return func(s *MetaService) {
		s.handler = handler
	}
}

// WithStatusConfig configures heartbeats. A zero interval disables status export.
func WithStatusConfig(c *StatusConf) Option {
	return func(s *MetaService) {
		s.conf = c
	}
}
