// Package meta runs periodic callbacks and tick-driven state machines.
package meta

import (
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

var metaLog = logrus.WithField("component", "meta")

// LoopRunHook supplies callbacks for one run. Only Working is required.
type LoopRunHook struct {
	BeforeRun  func() error
	Working    func() error
	Stalling   func() error
	BeforeQuit func() error
}

// LoopConfig controls the timer and callback cadence.
type LoopConfig struct {
	Tick        uint32 // Tick duration in milliseconds. Zero selects one second.
	Work        uint32 // Ticks between Working calls. Zero runs on every tick.
	Idle        uint32 // Ticks between Stalling calls. Zero runs on every tick.
	Sync        bool   // Run callbacks in the calling goroutine.
	BailOnError bool   // End the loop on the first callback error.
}

// Loop runs periodic callbacks. Configure it before calling Run.
type Loop interface {
	Name() string
	Conf(conf LoopConfig) bool
	Run(hooks LoopRunHook)
	Alive() bool
	Stopped() bool
	Stop()
	Quit()
}

// LoopConf names the configuration accepted by Loop.Conf.
type LoopConf = LoopConfig

// LoopHooks names the callbacks accepted by Loop.Run.
type LoopHooks = LoopRunHook

// NewLoop creates an idle loop. Each run owns its ticker and completion signal.
func NewLoop(name string, conf LoopConfig) Loop {
	return &TimeWheelLoop{name: name, conf: conf}
}

// TimeWheelLoop runs hooks at multiples of a shared tick.
type TimeWheelLoop struct {
	name       string
	mu         sync.Mutex
	conf       LoopConfig
	quit, done chan struct{}
	stopped    bool
}

// Name returns the loop name.
func (l *TimeWheelLoop) Name() string {
	return l.name
}

// Conf updates the configuration before Run.
func (l *TimeWheelLoop) Conf(conf LoopConfig) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done != nil {
		return false
	}
	l.conf, l.stopped = conf, false
	return true
}

// Run starts sequential callbacks. Use Quit to request shutdown from a hook.
func (l *TimeWheelLoop) Run(hooks LoopRunHook) {
	if hooks.Working == nil {
		metaLog.WithField("loop", l.name).Error("loop callback missing")
		return
	}
	l.mu.Lock()
	if l.done != nil {
		l.mu.Unlock()
		metaLog.WithField("loop", l.name).Warn("loop already started")
		return
	}
	l.quit, l.done = make(chan struct{}), make(chan struct{})
	l.stopped = false
	l.mu.Unlock()

	metaLog.WithField("loop", l.name).Info("loop started")
	if l.conf.Sync {
		l.loop(&hooks)
	} else {
		go l.loop(&hooks)
	}
}

// Alive reports whether the loop is running.
func (l *TimeWheelLoop) Alive() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done != nil && !l.stopped
}

// Stopped reports whether shutdown has been requested or the loop has exited.
func (l *TimeWheelLoop) Stopped() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stopped
}

// Quit requests shutdown without waiting for callbacks to finish.
func (l *TimeWheelLoop) Quit() { l.stop() }

// Stop waits for the current run, including a previous call to Quit.
func (l *TimeWheelLoop) Stop() {
	if done := l.stop(); done != nil {
		<-done
	}
}

func (l *TimeWheelLoop) stop() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done != nil && !l.stopped {
		close(l.quit)
	}
	l.stopped = true
	return l.done
}

func (l *TimeWheelLoop) runHook(pos string, hook func() error) bool {
	if err := hook(); err != nil && l.conf.BailOnError {
		metaLog.WithFields(logrus.Fields{"loop": l.name, "hook": pos}).WithError(err).Error("loop hook failed")
		return false
	}

	return true
}

func (l *TimeWheelLoop) loop(hooks *LoopRunHook) {
	defer func() {
		l.mu.Lock()
		close(l.done)
		l.done, l.stopped = nil, true
		l.mu.Unlock()
	}()
	interval := time.Duration(l.conf.Tick) * time.Millisecond
	if interval == 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var ticks uint32
	if hooks.BeforeRun != nil && !l.runHook("BeforeRun", hooks.BeforeRun) {
		return
	}
	for {
		select {
		case <-l.quit:
			if hooks.BeforeQuit != nil && !l.runHook("BeforeQuit", hooks.BeforeQuit) {
				return
			}
			metaLog.WithField("loop", l.name).Info("loop stopped")
			return
		case <-ticker.C:
			ticks++
			if (l.conf.Work == 0 || ticks%l.conf.Work == 0) && !l.runHook("Working", hooks.Working) {
				return
			}
			if hooks.Stalling != nil && (l.conf.Idle == 0 || ticks%l.conf.Idle == 0) && !l.runHook("Stalling", hooks.Stalling) {
				return
			}
		}
	}
}
