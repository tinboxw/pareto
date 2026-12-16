package service

import "sync"

// Keep the lock across state transitions only. Hooks may themselves call Stop.
type lifecycle struct {
	sync.Mutex
	starting, stopping bool
}

func (s *MetaService) lifecycle() *lifecycle { return &s.run }

func control(s Service) *lifecycle {
	if m, ok := s.(interface{ lifecycle() *lifecycle }); ok {
		return m.lifecycle()
	}
	// Standalone implementations manage their own state transitions.
	return &lifecycle{}
}

func (s *MetaService) openMessaging() bool {
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	if (s.closed && s.owned) || s.messager.IsClosed() {
		return false
	}
	s.closed = false
	return true
}

func (run *lifecycle) begin(s Service) bool {
	run.Lock()
	defer run.Unlock()
	state := s.State()
	if run.starting || run.stopping || (state != Offline && state != Stopped) {
		return false
	}
	if m, ok := s.(interface{ openMessaging() bool }); ok && !m.openMessaging() {
		return false
	}
	run.starting = true
	s.SetState(Offline)
	return true
}

func (run *lifecycle) advance(s Service, from, to State) bool {
	run.Lock()
	defer run.Unlock()
	if run.stopping || s.State() != from {
		return false
	}
	// A borrowed transport may close while a registration or startup hook runs.
	if m := s.Messager(); m != nil && m.IsClosed() {
		run.stopping = true
		s.SetState(Stopping)
		return false
	}
	s.SetState(to)
	return true
}

// Start publishes Starting before running application hooks, then Servicing.
// A stopped service can be restarted with a borrowed, still open messager.
func Start(s Service) bool {
	run := control(s)
	if !run.begin(s) {
		return false
	}
	started := run.start(s)
	run.Lock()
	run.starting = false
	stop := run.stopping
	if !started {
		run.stopping = false
	}
	run.Unlock()
	if started && stop {
		run.shutdown(s)
		return false
	}
	return started && s.State() == Servicing
}

func (run *lifecycle) start(s Service) bool {
	entry := serviceLog.WithField("service", s.Name())
	if !s.Registrar().Register() {
		entry.Error("service registration failed")
		s.SetState(Stopped)
		s.CloseMessaging()
		return false
	}
	if s.State() == Offline {
		if err := s.AfterRegistered(); err != nil {
			entry.WithError(err).Error("private handler registration failed")
			finish(s)
			return false
		}
	}
	if !run.advance(s, Offline, Starting) {
		finish(s)
		return false
	}
	return run.initialize(s)
}

func (run *lifecycle) initialize(s Service) bool {
	entry := serviceLog.WithField("service", s.Name())
	s.Registrar().EnableStatusExport()
	entry.Info("service starting")
	if s.State() == Starting {
		s.BeforeStarting()
	}
	if s.State() != Starting {
		finish(s)
		return false
	}
	if !s.Startup() {
		entry.Error("service startup failed")
		finish(s)
		return false
	}
	if s.State() == Starting {
		s.AfterStarting()
	}
	if s.State() == Starting {
		s.CheckRecovery(s.Registrar().StatusList())
		entry.Debug("recovery check completed")
	}
	if run.advance(s, Starting, Servicing) {
		s.Registrar().ReportStatus()
		if s.State() == Servicing {
			entry.Info("service started")
		}
	}
	return true
}

// Stop runs shutdown hooks once. During startup the active hook finishes first.
func Stop(s Service) {
	run := control(s)
	run.Lock()
	state := s.State()
	if run.stopping || state == Stopped || state == Stopping {
		run.Unlock()
		return
	}
	run.stopping = true
	s.SetState(Stopping)
	starting := run.starting
	run.Unlock()
	if !starting {
		run.shutdown(s)
	}
}

func (run *lifecycle) shutdown(s Service) {
	defer func() {
		run.Lock()
		run.stopping = false
		run.Unlock()
	}()
	s.SetReady(false)
	s.Registrar().ReportStatus()
	serviceLog.WithField("service", s.Name()).Info("service stopping")
	s.BeforeStopping()
	s.Shutdown()
	s.AfterStopping()
	finish(s)
}

func finish(s Service) {
	s.Registrar().DisableStatusExport()
	s.SetState(Stopped)
	s.Registrar().Unregister()
	s.CloseMessaging()
	serviceLog.WithField("service", s.Name()).Info("service stopped")
}
