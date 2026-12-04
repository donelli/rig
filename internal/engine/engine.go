// Package engine schedules services according to their dependency graph:
// waiting on depends_on, gating manual (auto_init: false) services behind a
// trigger, limiting concurrent startups to max_parallel_updates, running
// readiness probes, and supervising long-running processes.
package engine

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eduardopellenz/rig/internal/bus"
	"github.com/eduardopellenz/rig/internal/config"
	"github.com/eduardopellenz/rig/internal/graph"
	"github.com/eduardopellenz/rig/internal/probe"
	"github.com/eduardopellenz/rig/internal/resource"
	"github.com/eduardopellenz/rig/internal/supervisor"
)

const defaultStopGrace = 5 * time.Second

type Engine struct {
	cfg      *config.Config
	graph    *graph.Graph
	services map[string]config.Service
	bus      *bus.Bus
	sem      semaphore

	mu              sync.RWMutex
	statuses        map[string]Status
	changed         chan struct{} // closed and replaced on every status change, so waiters can re-check
	triggers        map[string]chan struct{}
	triggerOne      map[string]*sync.Once
	processes       map[string]*supervisor.Process
	restartMu       map[string]*sync.Mutex       // serializes start/stop per service, across the initial run and any Restart
	intentionalStop map[string]bool              // set just before Restart stops a process, so its watcher doesn't report a false crash
	rootCtx         context.Context              // set once Up() starts; Restart reuses it
	targets         map[string]map[string]string // consumer -> provider it uses -> targetLocal/targetFallback, as of its last start
	switching       map[string]bool              // consumer whose restart onto new provider values is under way

	wg sync.WaitGroup // tracks every long-lived per-service goroutine, including restarts

	shuttingDown atomic.Bool
}

func New(cfg *config.Config) (*Engine, error) {
	nodes := make([]graph.Node, 0, len(cfg.Services))
	services := make(map[string]config.Service, len(cfg.Services))
	for _, s := range cfg.Services {
		nodes = append(nodes, graph.Node{Name: s.Name, DependsOn: s.DependsOn})
		services[s.Name] = s
	}

	g, err := graph.Build(nodes)
	if err != nil {
		return nil, fmt.Errorf("building dependency graph: %w", err)
	}

	e := &Engine{
		cfg:             cfg,
		graph:           g,
		services:        services,
		bus:             bus.New(),
		sem:             newSemaphore(cfg.Settings.MaxParallelUpdates),
		statuses:        make(map[string]Status, len(services)),
		changed:         make(chan struct{}),
		triggers:        make(map[string]chan struct{}, len(services)),
		triggerOne:      make(map[string]*sync.Once, len(services)),
		processes:       make(map[string]*supervisor.Process, len(services)),
		restartMu:       make(map[string]*sync.Mutex, len(services)),
		intentionalStop: make(map[string]bool, len(services)),
		targets:         make(map[string]map[string]string),
		switching:       make(map[string]bool),
	}

	for name, svc := range services {
		// A manual service shows as manual right away, even before its
		// dependencies are ready: it won't start until it's triggered.
		if svc.AutoInitEnabled() {
			e.statuses[name] = StatusPending
		} else {
			e.statuses[name] = StatusManual
		}
		e.triggers[name] = make(chan struct{})
		e.triggerOne[name] = &sync.Once{}
		e.restartMu[name] = &sync.Mutex{}
	}

	return e, nil
}

func (e *Engine) Bus() *bus.Bus { return e.bus }

// Trigger fires a manual (auto_init: false) service that is waiting to
// start, together with every manual service it depends on (directly or
// not), so triggering a service starts everything it needs. Safe to call
// multiple times; each service's trigger only fires once.
func (e *Engine) Trigger(name string) error {
	if _, ok := e.services[name]; !ok {
		return fmt.Errorf("unknown service %q", name)
	}
	seen := map[string]bool{}
	var fire func(string)
	fire = func(n string) {
		if seen[n] {
			return
		}
		seen[n] = true
		e.mu.RLock()
		once, ch := e.triggerOne[n], e.triggers[n]
		e.mu.RUnlock()
		// Harmless for auto-start services: nothing waits on their channel
		once.Do(func() { close(ch) })
		for _, dep := range e.services[n].DependsOn {
			fire(dep)
		}
	}
	fire(name)
	return nil
}

// Restart (re)starts a service outside of the normal dependency-wait flow:
//   - manual (not yet triggered): delegates to Trigger — nothing is running
//     yet, so there's nothing to stop.
//   - pending/blocked: rejected — the service hasn't been scheduled to run
//     yet (its depends_on hasn't settled), so starting it now would race
//     with the scheduler eventually starting it itself.
//   - anything else (starting/healthy/failed/stopped): stops the current
//     process if one exists, then runs the service again from scratch.
//
// Concurrent calls (including a concurrent initial start) for the same
// service are serialized via restartMu, so this is safe to call at any
// point after Up() begins.
func (e *Engine) Restart(name string) error {
	e.mu.RLock()
	_, ok := e.services[name]
	status := e.statuses[name]
	rootCtx := e.rootCtx
	lock := e.restartMu[name]
	e.mu.RUnlock()

	if !ok {
		return fmt.Errorf("unknown service %q", name)
	}
	if rootCtx == nil {
		return fmt.Errorf("engine is not running")
	}

	switch status {
	case StatusPending, StatusBlocked:
		return fmt.Errorf("service %q has not started yet (status: %s)", name, status)
	case StatusManual:
		return e.Trigger(name)
	}

	lock.Lock()
	defer lock.Unlock()

	e.mu.Lock()
	proc := e.processes[name]
	delete(e.processes, name)
	if proc != nil {
		e.intentionalStop[name] = true
	}
	e.mu.Unlock()

	if proc != nil {
		e.setStatus(name, StatusStopping)
		_ = proc.Stop(defaultStopGrace)
	}

	e.startService(rootCtx, name)
	return nil
}

// Stop stops a currently running service (starting or healthy) and leaves
// it stopped — unlike Restart, nothing runs again until Resume-via-Restart
// (or Trigger, for a manual service) is called. Rejected for any status
// without a live process to stop. Serialized against Restart/the initial
// start via the same restartMu as Restart.
func (e *Engine) Stop(name string) error {
	e.mu.RLock()
	_, ok := e.services[name]
	status := e.statuses[name]
	lock := e.restartMu[name]
	e.mu.RUnlock()

	if !ok {
		return fmt.Errorf("unknown service %q", name)
	}

	switch status {
	case StatusStarting, StatusHealthy:
		// proceed
	default:
		return fmt.Errorf("service %q is not running (status: %s)", name, status)
	}

	lock.Lock()
	defer lock.Unlock()

	e.mu.Lock()
	proc := e.processes[name]
	delete(e.processes, name)
	if proc != nil {
		e.intentionalStop[name] = true
	}
	e.mu.Unlock()

	if proc == nil {
		return fmt.Errorf("service %q has no running process", name)
	}

	e.setStatus(name, StatusStopping)
	_ = proc.Stop(defaultStopGrace)
	e.setStatus(name, StatusStopped)
	return nil
}

// Status returns a point-in-time snapshot of every service, in dependency
// order.
func (e *Engine) Status() []ServiceStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]ServiceStatus, 0, len(e.services))
	for _, name := range e.graph.Order() {
		svc := e.services[name]
		pid := -1
		if p, ok := e.processes[name]; ok {
			pid = p.Pid()
		}
		var uses map[string]string
		if got := e.targets[name]; len(got) > 0 {
			uses = make(map[string]string, len(got))
			for provider, target := range got {
				uses[provider] = target
			}
		}
		out = append(out, ServiceStatus{
			Name:   name,
			Status: e.statuses[name],
			Labels: svc.Labels,
			PID:    pid,
			Uses:   uses,
		})
	}
	return out
}

// Up runs every service to completion (one-shot) or until healthy (serve),
// then blocks until ctx is cancelled, at which point it stops all running
// processes and returns.
func (e *Engine) Up(ctx context.Context) error {
	e.mu.Lock()
	e.rootCtx = ctx
	e.mu.Unlock()

	for _, name := range e.graph.Order() {
		name := name
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.runService(ctx, name)
		}()
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.watchProviders(ctx)
	}()

	<-ctx.Done()
	e.shuttingDown.Store(true)
	e.stopAll()
	e.wg.Wait()
	return ctx.Err()
}

// runService waits for a manual trigger (if applicable), then on
// depends_on, then hands off to startService under this service's restart lock — the same
// lock any later Restart call must also acquire, so the two can never run
// concurrently for the same service.
func (e *Engine) runService(ctx context.Context, name string) {
	svc := e.services[name]

	// The trigger comes first, so a manual service stays "manual" until it's
	// triggered, then goes through the same pending/blocked wait for its
	// dependencies as any other service.
	if !svc.AutoInitEnabled() {
		select {
		case <-e.triggerCh(name):
		case <-ctx.Done():
			return
		}
		e.setStatus(name, StatusPending)
	}

	if !e.waitForDeps(ctx, name, svc.DependsOn) {
		return
	}
	if !e.waitForProviders(ctx, name) {
		return
	}

	e.mu.RLock()
	lock := e.restartMu[name]
	e.mu.RUnlock()

	lock.Lock()
	e.startService(ctx, name)
	lock.Unlock()
}

// waitForDeps blocks until every dependency is healthy. While one of them is
// failed or blocked, the service shows as blocked, but it keeps waiting: once
// the dependency is fixed and restarted, the service starts on its own.
// While one is manual (not triggered yet), the service shows as manual too,
// since it won't start until that one is triggered. Returns false if ctx is
// cancelled first.
func (e *Engine) waitForDeps(ctx context.Context, name string, deps []string) bool {
	for {
		e.mu.RLock()
		ready, broken, manual := true, false, false
		for _, dep := range deps {
			switch e.statuses[dep] {
			case StatusHealthy:
			case StatusFailed, StatusBlocked:
				ready, broken = false, true
			case StatusManual:
				ready, manual = false, true
			default:
				ready = false
			}
		}
		current := e.statuses[name]
		changed := e.changed
		e.mu.RUnlock()

		if ready {
			return true
		}
		want := StatusPending
		switch {
		case broken:
			want = StatusBlocked
		case manual:
			want = StatusManual
		}
		if current != want {
			e.setStatus(name, want)
		}

		select {
		case <-changed:
		case <-ctx.Done():
			return false
		}
	}
}

// startService runs the service's command once: acquires the parallelism
// semaphore, starts the process, waits for readiness (serve_cmd) or exit
// (cmd), and reports the resulting status. Callers must hold this service's
// restartMu. Returns whether it reached a successful terminal state.
func (e *Engine) startService(ctx context.Context, name string) bool {
	svc := e.services[name]

	if err := e.sem.Acquire(ctx); err != nil {
		return false
	}
	var semOnce sync.Once
	releaseSem := func() { semOnce.Do(e.sem.Release) }
	defer releaseSem()

	e.setStatus(name, StatusStarting)

	argv, err := resource.SplitArgv(svc.Command())
	if err != nil {
		e.failf(name, "invalid command: %v", err)
		return false
	}

	env := e.resolveEnv(name)

	proc, err := supervisor.Start(supervisor.StartOptions{
		Name: name,
		Argv: argv,
		Dir:  svc.Dir,
		Env:  mergeEnv(env),
		Bus:  e.bus,
	})
	if err != nil {
		e.failf(name, "failed to start: %v", err)
		return false
	}

	e.mu.Lock()
	e.processes[name] = proc
	e.mu.Unlock()

	if svc.IsServe() {
		if svc.Readiness != nil {
			// Give up on the probe as soon as the process exits: it can't
			// become ready anymore (e.g. a script that bails out on a
			// missing .env), and probing forever would hide that.
			probeCtx, cancelProbe := context.WithCancel(ctx)
			go func() {
				select {
				case <-proc.Done():
					cancelProbe()
				case <-probeCtx.Done():
				}
			}()
			err := probe.Wait(probeCtx, readinessSpec(svc.Dir, *svc.Readiness))
			cancelProbe()
			releaseSem()
			if err != nil {
				e.mu.Lock()
				if e.processes[name] == proc {
					delete(e.processes, name)
				}
				e.mu.Unlock()
				switch {
				case e.shuttingDown.Load() || ctx.Err() != nil:
					_ = proc.Stop(defaultStopGrace)
					e.setStatus(name, StatusStopped)
				case proc.Exited():
					e.failf(name, "exited before becoming ready: %v", exitDescription(proc.Wait()))
				default:
					_ = proc.Stop(defaultStopGrace)
					e.failf(name, "readiness probe failed: %v", err)
				}
				return false
			}
		} else {
			releaseSem()
		}
		e.setStatus(name, StatusHealthy)

		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.watchServe(name, proc)
		}()
		return true
	}

	// One-shot: the semaphore is held for the whole run, since the command
	// itself is the unit of parallel-limited work.
	if err := proc.Wait(); err != nil {
		e.failf(name, "exited with error: %v", err)
		return false
	}
	e.setStatus(name, StatusHealthy)
	return true
}

func (e *Engine) watchServe(name string, proc *supervisor.Process) {
	_ = proc.Wait()

	e.mu.Lock()
	intentional := e.intentionalStop[name]
	delete(e.intentionalStop, name)
	e.mu.Unlock()

	if e.shuttingDown.Load() {
		e.setStatus(name, StatusStopped)
		return
	}
	if intentional {
		// Stopped on purpose by Restart, which starts a fresh process right
		// after this — don't flag the expected exit as a crash.
		return
	}
	// Crashed after having been healthy.
	e.setStatus(name, StatusFailed)
}

func (e *Engine) stopAll() {
	e.mu.RLock()
	procs := make(map[string]*supervisor.Process, len(e.processes))
	for k, v := range e.processes {
		procs[k] = v
	}
	e.mu.RUnlock()

	var wg sync.WaitGroup
	for name, proc := range procs {
		name, proc := name, proc
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = proc.Stop(defaultStopGrace)
			_ = name
		}()
	}
	wg.Wait()
}

func (e *Engine) triggerCh(name string) chan struct{} {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.triggers[name]
}

func (e *Engine) setStatus(name string, status Status) {
	e.mu.Lock()
	e.statuses[name] = status
	close(e.changed)
	e.changed = make(chan struct{})
	e.mu.Unlock()
	e.bus.Publish(bus.Event{Type: bus.EventStatus, Service: name, Status: string(status)})
}

func (e *Engine) failf(name, format string, args ...any) {
	e.setStatus(name, StatusFailed)
	e.logf(name, format, args...)
}

// logf writes a line from rig itself into the service's log.
func (e *Engine) logf(name, format string, args ...any) {
	e.bus.Publish(bus.Event{
		Type:    bus.EventLog,
		Service: name,
		Stream:  "rig",
		Line:    fmt.Sprintf(format, args...),
	})
}

func exitDescription(err error) string {
	if err == nil {
		return "exit status 0"
	}
	return err.Error()
}

func readinessSpec(dir string, r config.Readiness) probe.Spec {
	var checker probe.Checker
	switch {
	case r.HTTP != nil:
		checker = probe.HTTP{Port: r.HTTP.Port, Path: r.HTTP.Path}
	case r.TCP != nil:
		checker = probe.TCP{Port: r.TCP.Port}
	case r.Exec != nil:
		checker = probe.Exec{Cmd: r.Exec.Cmd, Dir: dir}
	default:
		checker = probe.TCP{Port: 0} // will simply fail fast if misconfigured
	}
	return probe.Spec{
		Checker:          checker,
		InitialDelay:     r.InitialDelay.Duration(),
		Period:           r.Period.Duration(),
		Timeout:          r.Timeout.Duration(),
		SuccessThreshold: r.SuccessThreshold,
	}
}

func mergeEnv(overrides map[string]string) []string {
	env := os.Environ()
	for k, v := range overrides {
		env = append(env, fmt.Sprintf("%s=%s", k, v))
	}
	return env
}
