package engine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/eduardopellenz/rig/internal/config"
)

func readyAfter(delay time.Duration) *config.Readiness {
	return &config.Readiness{
		Exec:             &config.ExecProbe{Cmd: trivialOKArgv()},
		InitialDelay:     config.Duration(delay),
		Period:           config.Duration(100 * time.Millisecond),
		Timeout:          config.Duration(500 * time.Millisecond),
		SuccessThreshold: 1,
	}
}

func providerConfig(autoInit bool, delay time.Duration) *config.Config {
	return &config.Config{
		Settings: config.Settings{MaxParallelUpdates: 5},
		Services: []config.Service{
			{
				Name:      "memory",
				ServeCmd:  longRunningCmd(),
				AutoInit:  &autoInit,
				Readiness: readyAfter(delay),
				Provides: map[string]config.Provided{
					"MEMORY_URL": {Local: "http://localhost:8090", Fallback: "https://memory.staging"},
					"MEMORY_KEY": {Local: "local-key"},
				},
			},
			{
				Name:      "api",
				ServeCmd:  longRunningCmd(),
				Readiness: readyAfter(0),
				Uses:      []string{"memory"},
				Env:       map[string]string{"OWN": "1"},
			},
		},
	}
}

func waitFor(t *testing.T, what string, timeout time.Duration, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func usesOf(e *Engine, name, provider string) string {
	for _, s := range e.Status() {
		if s.Name == name {
			return s.Uses[provider]
		}
	}
	return ""
}

func TestResolveEnvPicksValuesByProviderStatus(t *testing.T) {
	cfg := providerConfig(false, 0)
	cfg.Services[1].Env["MEMORY_URL"] = "pinned"
	e, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	env := e.resolveEnv("api")
	if env["MEMORY_URL"] != "pinned" || env["OWN"] != "1" {
		t.Fatalf("own env should win: %v", env)
	}
	if _, set := env["MEMORY_KEY"]; set {
		t.Fatalf("an empty fallback should leave the var unset: %v", env)
	}

	delete(cfg.Services[1].Env, "MEMORY_URL")
	e, _ = New(cfg)
	if got := e.resolveEnv("api")["MEMORY_URL"]; got != "https://memory.staging" {
		t.Fatalf("manual provider: got %q, want the fallback", got)
	}
	e.statuses["memory"] = StatusHealthy
	env = e.resolveEnv("api")
	if env["MEMORY_URL"] != "http://localhost:8090" || env["MEMORY_KEY"] != "local-key" {
		t.Fatalf("healthy provider: got %v, want the local values", env)
	}
}

// TestConsumerFollowsProvider starts api on the fallback while memory is
// manual, then checks it is restarted onto local when memory comes up and
// back onto the fallback when memory is stopped.
func TestConsumerFollowsProvider(t *testing.T) {
	e, err := New(providerConfig(false, 0))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = e.Up(ctx)
	}()

	waitFor(t, "api on the fallback", 5*time.Second, func() bool {
		return statusOf(t, e.Status(), "api") == StatusHealthy && usesOf(e, "api", "memory") == targetFallback
	})
	firstPID := pidOf(t, e.Status(), "api")

	if err := e.Trigger("memory"); err != nil {
		t.Fatalf("Trigger: %v", err)
	}
	waitFor(t, "api restarted onto local", 5*time.Second, func() bool {
		return statusOf(t, e.Status(), "api") == StatusHealthy && usesOf(e, "api", "memory") == targetLocal
	})
	localPID := pidOf(t, e.Status(), "api")
	if localPID == firstPID {
		t.Fatalf("api was not restarted (pid %d)", localPID)
	}

	if err := e.Stop("memory"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	waitFor(t, "api restarted onto the fallback", 5*time.Second, func() bool {
		return statusOf(t, e.Status(), "api") == StatusHealthy && usesOf(e, "api", "memory") == targetFallback &&
			pidOf(t, e.Status(), "api") != localPID
	})

	cancel()
	wg.Wait()
}

// TestConsumerWaitsForStartingProvider checks that a consumer starting while
// its provider is still becoming ready waits for it and boots on local once,
// instead of booting on the fallback and restarting.
func TestConsumerWaitsForStartingProvider(t *testing.T) {
	e, err := New(providerConfig(true, 800*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = e.Up(ctx)
	}()

	waitFor(t, "api healthy", 5*time.Second, func() bool {
		return statusOf(t, e.Status(), "api") == StatusHealthy
	})
	if got := usesOf(e, "api", "memory"); got != targetLocal {
		t.Fatalf("api started on %q, want local", got)
	}
	pid := pidOf(t, e.Status(), "api")
	time.Sleep(500 * time.Millisecond)
	if now := pidOf(t, e.Status(), "api"); now != pid {
		t.Fatalf("api was restarted (pid %d -> %d)", pid, now)
	}

	cancel()
	wg.Wait()
}

// TestMutualUsesDoNotDeadlock checks two services that use each other both
// start instead of waiting on one another forever.
func TestMutualUsesDoNotDeadlock(t *testing.T) {
	provides := map[string]config.Provided{"URL": {Local: "l", Fallback: "f"}}
	cfg := &config.Config{
		Settings: config.Settings{MaxParallelUpdates: 5},
		Services: []config.Service{
			{Name: "a", ServeCmd: longRunningCmd(), Readiness: readyAfter(0), Uses: []string{"b"}, Provides: provides},
			{Name: "b", ServeCmd: longRunningCmd(), Readiness: readyAfter(0), Uses: []string{"a"}, Provides: map[string]config.Provided{"OTHER": {Local: "l"}}},
		},
	}
	e, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = e.Up(ctx)
	}()

	waitFor(t, "both healthy on local", 5*time.Second, func() bool {
		return usesOf(e, "a", "b") == targetLocal && usesOf(e, "b", "a") == targetLocal &&
			statusOf(t, e.Status(), "a") == StatusHealthy && statusOf(t, e.Status(), "b") == StatusHealthy
	})

	cancel()
	wg.Wait()
}
