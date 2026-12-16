package service

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/ipc"
)

type startingService struct {
	*MetaService
	recovered *StatusList
	resume    chan struct{}
}

func (s *startingService) Startup() bool {
	<-s.resume
	s.SetReady(true)
	return true
}

func (s *startingService) CheckRecovery(list *StatusList) { s.recovered = list }

func TestHeartbeatDuringStartup(t *testing.T) {
	addr := testRegistry(t)
	m := EnableMonitor(addr)
	require.NotNil(t, m)
	t.Cleanup(DisableMonitor)
	peer := NewMetaService(&Descriptor{Name: "peer", Registry: addr})
	require.NotNil(t, peer)
	require.True(t, Start(peer))
	t.Cleanup(func() { Stop(peer) })
	require.Eventually(t, func() bool { return m.GetStatus("peer") != nil }, time.Second, time.Millisecond)

	s := &startingService{
		MetaService: NewMetaService(&Descriptor{Name: "slow", Registry: addr},
			WithStatusConfig(&StatusConf{Interval: 1})),
		resume: make(chan struct{}),
	}
	require.NotNil(t, s.MetaService)
	resume := sync.OnceFunc(func() { close(s.resume) })
	done := make(chan struct{})
	var started bool
	go func() {
		defer close(done)
		started = Start(s)
	}()
	t.Cleanup(func() {
		resume()
		<-done
		if started {
			Stop(s)
		}
	})

	require.Eventually(t, func() bool { return m.GetStatus("slow") != nil }, time.Second, time.Millisecond)
	first := m.GetStatus("slow")
	require.Equal(t, Starting, first.State)
	require.False(t, first.Ready)
	require.Eventually(t, func() bool {
		next := m.GetStatus("slow")
		return next != nil && next.State == Starting && next.Time > first.Time
	}, 3*time.Second, 10*time.Millisecond)
	resume()
	<-done
	require.True(t, started)
	require.NotNil(t, s.recovered)
	var names []string
	for _, status := range s.recovered.Services {
		names = append(names, status.Name)
	}
	require.Contains(t, names, "peer")
	require.NotContains(t, names, "slow")
	require.Eventually(t, func() bool {
		status := m.GetStatus("slow")
		return status != nil && status.State == Servicing && status.Ready
	}, time.Second, time.Millisecond)
}

type reportingService struct {
	*MetaService
	frames        chan Status
	readyOnReport bool
	block         chan struct{}
	stopping      chan struct{}
}

func (s *reportingService) Shutdown() { close(s.stopping) }

// Some applications evaluate readiness while building a heartbeat.
func (s *reportingService) MarshalStatus() []byte {
	if s.readyOnReport && s.State() == Servicing {
		s.SetReady(true)
	}
	return s.MetaService.MarshalStatus()
}

func (s *reportingService) Notify(_ string, data []byte) error {
	var status Status
	if err := json.Unmarshal(data, &status); err != nil {
		return err
	}
	s.frames <- status
	if status.State == Servicing && status.Ready {
		<-s.block
	}
	return nil
}

func newReportingService() *reportingService {
	s := &reportingService{
		frames:   make(chan Status, 12),
		block:    make(chan struct{}),
		stopping: make(chan struct{}),
	}
	s.MetaService = NewMetaService(&Descriptor{Name: Registry, Registry: "in-process"},
		WithMessager(&ipc.Messager{}), WithRegistrar(NewRegistrar(s)), WithStatusConfig(&StatusConf{Interval: 60}))
	return s
}

func TestReadinessSampleIsReportedOnce(t *testing.T) {
	s := newReportingService()
	close(s.block)
	s.readyOnReport = true
	require.True(t, Start(s))
	Stop(s)
	close(s.frames)
	var states []State
	for status := range s.frames {
		states = append(states, status.State)
		require.Equal(t, status.State == Servicing, status.Ready)
	}
	require.Equal(t, []State{Starting, Servicing, Stopping, Stopped}, states)
}

func TestStopWaitsForImmediateReport(t *testing.T) {
	s := newReportingService()
	require.True(t, Start(s))
	release := sync.OnceFunc(func() { close(s.block) })
	t.Cleanup(release)
	next := func() Status {
		t.Helper()
		select {
		case status := <-s.frames:
			return status
		case <-time.After(time.Second):
			t.Fatal("missing status frame")
			return Status{}
		}
	}
	require.Equal(t, Starting, next().State)
	require.Equal(t, Servicing, next().State)
	s.readyOnReport = true
	go s.Registrar().ReportStatus()
	require.True(t, next().Ready)
	done := make(chan struct{})
	go func() { Stop(s); close(done) }()
	select {
	case <-s.stopping:
	case <-time.After(time.Second):
		t.Fatal("shutdown hook blocked")
	}
	require.Equal(t, Stopping, s.State())
	release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stop blocked by status export")
	}
	require.Equal(t, Stopping, next().State)
	require.Equal(t, Stopped, next().State)
	Stop(s)
	s.SetReady(true)
	s.Registrar().ReportStatus()
	require.False(t, s.Ready())
	require.Empty(t, s.frames)
}

type blockedStartup struct {
	*MetaService
	entered, resume chan struct{}
	after, shutdown int
}

func (s *blockedStartup) Startup() bool {
	close(s.entered)
	<-s.resume
	return true
}

func (s *blockedStartup) AfterStarting() { s.after++ }
func (s *blockedStartup) Shutdown()      { s.shutdown++ }

func TestStopDuringStartup(t *testing.T) {
	s := &blockedStartup{
		MetaService: NewMetaService(&Descriptor{Name: Registry, Registry: testRegistry(t)}),
		entered:     make(chan struct{}), resume: make(chan struct{}),
	}
	done := make(chan bool, 1)
	go func() { done <- Start(s) }()
	select {
	case <-s.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("startup hook did not run")
	}
	Stop(s)
	require.False(t, Start(s))
	close(s.resume)
	select {
	case ok := <-done:
		require.False(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("startup did not return")
	}
	require.Equal(t, Stopped, s.State())
	require.Zero(t, s.after)
	require.Equal(t, 1, s.shutdown)
	require.True(t, s.Messager().Bus.(*ipc.NatsBus).IsClosed())
	require.False(t, Start(s), "owned connections have been released")
}

func TestBorrowedCloseDuringStartup(t *testing.T) {
	m := borrowedMessager(t, "local")
	s := &blockedStartup{
		MetaService: NewMetaService(&Descriptor{Name: "borrower", Registry: "local"}, WithMessager(m)),
		entered:     make(chan struct{}), resume: make(chan struct{}),
	}
	done := make(chan bool, 1)
	go func() { done <- Start(s) }()
	select {
	case <-s.entered:
	case <-time.After(time.Second):
		close(s.resume)
		t.Fatal("startup hook did not run")
	}
	m.RPC.Close()
	close(s.resume)
	select {
	case ok := <-done:
		defer Stop(s)
		require.False(t, ok)
	case <-time.After(time.Second):
		t.Fatal("startup did not return")
	}
	require.Equal(t, Stopped, s.State())
	require.Equal(t, 1, s.shutdown)
	require.NoError(t, m.Publish("still.open", nil))
}

type pausedRegistration struct {
	Registrar
	entered, resume chan struct{}
}

func (r *pausedRegistration) Register() bool {
	close(r.entered)
	<-r.resume
	return true
}

func TestStopDuringRegistration(t *testing.T) {
	s := newReportingService()
	pause := &pausedRegistration{Registrar: s.Registrar(), entered: make(chan struct{}), resume: make(chan struct{})}
	WithRegistrar(pause)(s.MetaService)
	done := make(chan bool, 1)
	go func() { done <- Start(s) }()
	<-pause.entered
	Stop(s)
	close(pause.resume)
	require.False(t, <-done)
	require.Equal(t, Stopped, s.State())
	require.Empty(t, s.frames)
}

func TestStopDuringFirstServingReport(t *testing.T) {
	s := newReportingService()
	s.readyOnReport = true
	done := make(chan bool, 1)
	go func() { done <- Start(s) }()
	release := sync.OnceFunc(func() { close(s.block) })
	defer release()
	for _, want := range []State{Starting, Servicing} {
		select {
		case frame := <-s.frames:
			require.Equal(t, want, frame.State)
		case <-time.After(time.Second):
			t.Fatal("missing startup frame")
		}
	}
	Stop(s)
	release()
	select {
	case ok := <-done:
		require.False(t, ok)
	case <-time.After(time.Second):
		t.Fatal("startup did not exit")
	}
	require.Equal(t, Stopped, s.State())
	select {
	case <-s.stopping:
	default:
		t.Fatal("shutdown hook was skipped")
	}
}
