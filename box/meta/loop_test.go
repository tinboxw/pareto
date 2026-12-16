package meta

import (
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"time"
)

func TestNewLoop(t *testing.T) {
	loop := NewLoop("monitor", LoopConfig{Tick: 1})
	worked := make(chan struct{}, 1)
	loop.Run(LoopRunHook{Working: func() error {
		select {
		case worked <- struct{}{}:
		default:
		}
		return nil
	}})
	select {
	case <-worked:
	case <-time.After(2 * time.Second):
		loop.Quit()
		t.Fatal("working hook did not run")
	}
	loop.Stop()
	if !loop.Stopped() {
		t.Fatal("loop still running after Stop")
	}
}

func TestLoopStopAfterEarlyExit(t *testing.T) {
	fail := func() error { return errors.New("test hook failed") }
	for _, stage := range []string{"idle", "before", "working"} {
		t.Run(stage, func(t *testing.T) {
			l := NewLoop("early", LoopConfig{Tick: 1, Sync: true, BailOnError: true})
			if stage != "idle" {
				hooks := LoopRunHook{Working: fail}
				if stage == "before" {
					hooks.BeforeRun = fail
				}
				l.Run(hooks)
				require.True(t, l.Stopped())
			}
			require.False(t, l.Alive())
			done := make(chan struct{})
			go func() { l.Stop(); l.Stop(); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("Stop blocked")
			}
		})
	}
}

func TestLoopConcurrentStopAndRestart(t *testing.T) {
	l := NewLoop("restart", LoopConfig{Tick: 1})
	for range 2 {
		started := make(chan struct{})
		var once sync.Once
		l.Run(LoopRunHook{Working: func() error { once.Do(func() { close(started) }); return nil }})
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("loop never ticked")
		}
		require.False(t, l.Conf(LoopConfig{}))
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() { defer wg.Done(); l.Quit(); l.Stop() }()
		}
		wg.Wait()
		require.True(t, l.Stopped())
	}
}
