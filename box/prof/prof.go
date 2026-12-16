// Package prof manages CPU, heap and HTTP profiling.
package prof

import (
	"net/http"
	_ "net/http/pprof" // Register the profiling handlers on the default mux.
	"os"
	"runtime"
	"runtime/pprof"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
)

var profLog = logrus.WithField("component", "prof")

// Options selects the profile destinations.
type Options struct {
	CPUFile *os.File
	MemFile *os.File

	// Endpoint is the optional HTTP listen address.
	Endpoint string
}

// Profiler manages the profiling process.
type Profiler struct {
	options *Options
	started bool
}

// NewProfiler uses cpu.prof, mem.prof and localhost:6060 when opt is nil.
func NewProfiler(opt *Options) *Profiler {
	if opt == nil {
		opt = &Options{}
		var err error
		if opt.CPUFile, err = os.Create("cpu.prof"); err != nil {
			profLog.WithField("path", "cpu.prof").WithError(err).Fatal("CPU profile creation failed")
		}

		opt.MemFile, err = os.Create("mem.prof")
		if err != nil {
			profLog.WithField("path", "mem.prof").WithError(err).Fatal("heap profile creation failed")
		}

		opt.Endpoint = "localhost:6060"
	}

	return &Profiler{options: opt}
}

// Start starts the profiler.
func (p *Profiler) Start() {
	if p.started {
		return
	}
	p.commit()
	p.started = true
}

// Stop stops the profiler.
func (p *Profiler) Stop() {
	if !p.started {
		return
	}
	p.started = false

	if p.options.CPUFile != nil {
		pprof.StopCPUProfile()
		_ = p.options.CPUFile.Close()
	}

	if p.options.MemFile != nil {
		// get up-to-date statistics
		runtime.GC()
		_ = pprof.WriteHeapProfile(p.options.MemFile)
		_ = p.options.MemFile.Close()
	}
}

// WithCPUFile replaces the CPU destination before profiling starts.
func (p *Profiler) WithCPUFile(f *os.File) {
	if p.started {
		profLog.Warn("CPU profile change ignored while running")
		return
	}
	p.options.CPUFile = replaceFile(p.options.CPUFile, f)
}

// WithMemFile replaces the heap destination before profiling starts.
func (p *Profiler) WithMemFile(f *os.File) {
	if p.started {
		profLog.Warn("heap profile change ignored while running")
		return
	}
	p.options.MemFile = replaceFile(p.options.MemFile, f)
}

func replaceFile(old, next *os.File) *os.File {
	if old != nil && old != next {
		_ = old.Close()
	}
	return next
}

// WithHTTPEndpoint sets the endpoint, which is set to
// localhost:6060 by default.
func (p *Profiler) WithHTTPEndpoint(ep string) {
	if p.started {
		profLog.Warn("profiler endpoint change ignored while running")
		return
	}

	if len(ep) > 0 {
		p.options.Endpoint = ep
	}
}

func (p *Profiler) commit() {
	if p.options.CPUFile != nil {
		f := p.options.CPUFile
		if err := pprof.StartCPUProfile(f); err != nil {
			profLog.WithError(err).Fatal("CPU profiling failed")
		}

		profLog.WithField("path", f.Name()).Info("CPU profiling enabled")
	}

	if p.options.MemFile != nil {
		// get up-to-date statistics
		runtime.GC()
		profLog.WithField("path", p.options.MemFile.Name()).Info("heap profiling enabled")
	}

	if p.options.Endpoint != "" && box.ValidateEndpoint(p.options.Endpoint) {
		go func() {
			err := http.ListenAndServe(p.options.Endpoint, nil)
			profLog.WithField("endpoint", p.options.Endpoint).WithError(err).Fatal("profiling server stopped")
		}()
	}
}
