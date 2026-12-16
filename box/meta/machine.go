package meta

import (
	"context"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

// Action defines the action to execute when a state is reached.
type Action func(args any)

// State runs Action every Ticks ticks, or on each tick when Ticks is zero.
type State[T string | int32] struct {
	Name   T
	Ticks  uint
	Action Action
	Args   interface{}

	tickCnt uint
	machine *StateMachine[T]
}

func (s *State[T]) trigger() {
	sm := s.machine
	sm.mu.Lock()
	if sm.current != s.Name {
		sm.mu.Unlock()
		return
	}
	s.tickCnt++
	count, trace := s.tickCnt, sm.trace
	sm.mu.Unlock()

	// Actions may transition to another state.
	if s.Action == nil || (s.Ticks != 0 && count%s.Ticks != 0) {
		return
	}
	if count%5 == 0 && trace && logrus.IsLevelEnabled(logrus.DebugLevel) {
		metaLog.WithFields(logrus.Fields{"machine": s.machine.name, "state": s.Name}).Debug("state action triggered")
	}
	s.Action(s.Args)
}

// StateMachine runs the current state on a ticker. Register states before startup.
type StateMachine[T string | int32] struct {
	name   string
	states map[T]*State[T] // not goroutine-safe, use in read-only mode after initialization

	starting T // name of starting state
	stopping T // name of stopping state
	saved    T // save state for later restore

	mu      sync.Mutex
	current T

	ticker    *time.Ticker
	precision time.Duration
	trace     bool

	ctx    context.Context
	cancel context.CancelFunc
	loopWG sync.WaitGroup
}

// NewStateMachine creates an idle machine that ticks at the supplied interval.
func NewStateMachine[T string | int32](name string, precision time.Duration) *StateMachine[T] {
	sm := &StateMachine[T]{
		name:      name,
		states:    make(map[T]*State[T]),
		precision: precision,
	}

	return sm
}

// GetState returns the current state.
func (sm *StateMachine[T]) GetState() T {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.current
}

// EnableStateTrace enables or disables the tracing of internal flow.
// It's disabled by default.
func (sm *StateMachine[T]) EnableStateTrace(on bool) {
	sm.mu.Lock()
	sm.trace = on
	sm.mu.Unlock()
}

// MoveToState selects a registered state and resets its counter on a transition.
func (sm *StateMachine[T]) MoveToState(s T) bool {
	sm.mu.Lock()
	previous := sm.current
	if previous == s {
		sm.mu.Unlock()
		if logrus.IsLevelEnabled(logrus.TraceLevel) {
			metaLog.WithFields(logrus.Fields{"machine": sm.name, "state": s}).Trace("state unchanged")
		}
		return true
	}

	state, exist := sm.states[s]
	if !exist {
		sm.mu.Unlock()
		metaLog.WithFields(logrus.Fields{"machine": sm.name, "state": s}).Error("state not found")
		return false
	}

	state.tickCnt = 0
	sm.current = s
	sm.mu.Unlock()
	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		metaLog.WithFields(logrus.Fields{"machine": sm.name, "from": previous, "to": s}).Debug("state transition")
	}

	return true
}

// RegisterState adds or replaces a state before startup.
func (sm *StateMachine[T]) RegisterState(s *State[T]) bool {
	if s == nil {
		metaLog.WithField("machine", sm.name).Error("invalid state ignored")
		return false
	}

	s.tickCnt = 0
	s.machine = sm
	sm.states[s.Name] = s

	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		metaLog.WithFields(logrus.Fields{"machine": sm.name, "state": s.Name}).Debug("state registered")
	}

	return true
}

// RegisterStates registers at least two states. The first starts the machine and the last stops it.
func (sm *StateMachine[T]) RegisterStates(ss []*State[T]) bool {
	if len(ss) <= 1 {
		metaLog.WithField("machine", sm.name).Error("at least two states required")
		return false
	}

	for _, s := range ss {
		if !sm.RegisterState(s) {
			return false
		}
	}

	sm.SetStartingState(ss[0].Name)
	sm.SetStoppingState(ss[len(ss)-1].Name)

	return true
}

// SetStartingState selects a registered initial state before startup.
func (sm *StateMachine[T]) SetStartingState(state T) bool {
	_, ok := sm.states[state]
	if !ok {
		metaLog.WithFields(logrus.Fields{"machine": sm.name, "state": state}).Error("starting state not registered")
		return false
	}

	sm.starting = state
	return true
}

// SetStoppingState selects a registered final state before startup.
func (sm *StateMachine[T]) SetStoppingState(state T) bool {
	_, ok := sm.states[state]
	if !ok {
		metaLog.WithFields(logrus.Fields{"machine": sm.name, "state": state}).Error("stopping state not registered")
		return false
	}

	sm.stopping = state
	return true
}

// Startup enters the starting state and starts the ticker.
func (sm *StateMachine[T]) Startup() bool {
	if len(sm.states) == 0 {
		metaLog.WithField("machine", sm.name).Error("no states registered")
		return false
	}

	if sm.ticker != nil {
		metaLog.WithField("machine", sm.name).Warn("state machine already running")
		return false
	}

	if _, ok := sm.states[sm.starting]; !ok {
		metaLog.WithField("machine", sm.name).Error("invalid starting state")
		return false
	}

	sm.ctx, sm.cancel = context.WithCancel(context.Background())
	if !sm.MoveToState(sm.starting) {
		sm.cancel()
		sm.ctx = nil
		return false
	}

	sm.ticker = time.NewTicker(sm.precision)

	sm.loopWG.Add(1)
	go sm.loop()
	metaLog.WithField("machine", sm.name).Info("state machine started")

	return true
}

// Shutdown waits for the loop to exit after triggering the stopping state.
func (sm *StateMachine[T]) Shutdown() {
	if sm.ticker == nil {
		metaLog.WithField("machine", sm.name).Info("state machine already stopped")
		return
	}

	metaLog.WithField("machine", sm.name).Info("state machine stopping")

	if _, ok := sm.states[sm.stopping]; ok {
		sm.MoveToState(sm.stopping)
	}

	if sm.cancel != nil {
		sm.cancel()
	}
	sm.loopWG.Wait()

	sm.ticker.Stop()
	sm.ticker = nil
	sm.cancel = nil
	sm.ctx = nil

	metaLog.WithField("machine", sm.name).Info("state machine stopped")
}

// Pause pauses the internal timer tick loop.
//
// Call only from the goroutine controlling the state machine.
func (sm *StateMachine[T]) Pause() {
	if sm.ticker == nil {
		return
	}
	sm.ticker.Stop()
}

// Resume resumes the internal timer tick loop.
//
// Call only from the goroutine controlling the state machine.
func (sm *StateMachine[T]) Resume() {
	if sm.ticker == nil {
		return
	}
	sm.ticker.Reset(sm.precision)
}

// SaveState saves the current state for restore.
//
// Call only from the goroutine controlling the state machine.
func (sm *StateMachine[T]) SaveState() {
	sm.saved = sm.GetState()
}

// RestoreState moves to the latest saved state.
//
// Call only from the goroutine controlling the state machine.
func (sm *StateMachine[T]) RestoreState() {
	sm.MoveToState(sm.saved)
}

// triggers execution of the action defined in current state.
func (sm *StateMachine[T]) trigger() {
	stateName := sm.GetState()

	// do not trigger stopping state here
	if stateName != sm.stopping {
		sm.triggerWithState(stateName)
	}
}

func (sm *StateMachine[T]) triggerWithState(stateName T) {
	state, ok := sm.states[stateName]
	if !ok {
		metaLog.WithFields(logrus.Fields{"machine": sm.name, "state": stateName}).Error("state not registered")
		return
	}
	state.trigger()
}

func (sm *StateMachine[T]) loop() {
	defer func() {
		sm.triggerWithState(sm.stopping)
		sm.loopWG.Done()
	}()

	// Trigger immediately once.
	sm.trigger()

	for {
		select {
		case <-sm.ctx.Done():
			metaLog.WithField("machine", sm.name).Info("state machine loop stopped")
			return
		case <-sm.ticker.C:
			sm.trigger()
		}
	}
}
