package engine

import (
	"context"
	"sort"
)

// A service that `uses` a provider gets the provider's `provides` env: the
// local values while the provider is healthy, the fallback values otherwise.
// When a provider settles into the other side while a consumer is running,
// the consumer is restarted so it picks up the new values.

const (
	targetLocal    = "local"
	targetFallback = "fallback"
)

// settledTarget reports which values a provider in this status should hand
// out, and false while it is on its way somewhere (not started yet, starting
// or stopping), when it is too early to tell.
func settledTarget(s Status) (string, bool) {
	switch s {
	case StatusHealthy:
		return targetLocal, true
	case StatusFailed, StatusStopped, StatusManual, StatusBlocked:
		return targetFallback, true
	default:
		return "", false
	}
}

// waitForProviders holds a service back while a provider it uses is about to
// start, starting or stopping, so it doesn't boot on the fallback only to be
// restarted a moment later. Providers that need this service themselves are
// never waited on. Returns false if ctx is cancelled first.
func (e *Engine) waitForProviders(ctx context.Context, name string) bool {
	for {
		e.mu.RLock()
		busy := false
		for _, provider := range e.services[name].Uses {
			if e.needs(provider, name) {
				continue
			}
			if _, settled := settledTarget(e.statuses[provider]); !settled {
				busy = true
			}
		}
		changed := e.changed
		e.mu.RUnlock()

		if !busy {
			return true
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return false
		}
	}
}

// resolveEnv returns the service's env: what its providers hand out right
// now, overridden by its own env. It records the targets it picked and logs
// them.
func (e *Engine) resolveEnv(name string) map[string]string {
	svc := e.services[name]
	if len(svc.Uses) == 0 {
		return svc.Env
	}

	env := map[string]string{}
	targets := make(map[string]string, len(svc.Uses))
	e.mu.Lock()
	for _, provider := range svc.Uses {
		target := targetFallback
		if e.statuses[provider] == StatusHealthy {
			target = targetLocal
		}
		targets[provider] = target
		for key, value := range e.services[provider].Provides {
			v := value.Fallback
			if target == targetLocal {
				v = value.Local
			}
			if v != "" {
				env[key] = v
			}
		}
	}
	e.targets[name] = targets
	delete(e.switching, name)
	e.mu.Unlock()

	for key, value := range svc.Env {
		env[key] = value
	}
	for _, provider := range sortedKeys(targets) {
		e.logf(name, "using %s: %s", provider, targets[provider])
	}
	return env
}

// watchProviders restarts every running serve consumer whose provider has
// settled on the other target since the consumer started. Runs until ctx is
// cancelled.
func (e *Engine) watchProviders(ctx context.Context) {
	for {
		type change struct{ consumer, provider, target string }
		var changes []change

		e.mu.Lock()
		changed := e.changed
		for consumer, got := range e.targets {
			if e.switching[consumer] || !e.services[consumer].IsServe() {
				continue
			}
			if s := e.statuses[consumer]; s != StatusStarting && s != StatusHealthy {
				continue
			}
			for _, provider := range sortedKeys(got) {
				want, settled := settledTarget(e.statuses[provider])
				if settled && want != got[provider] {
					e.switching[consumer] = true
					changes = append(changes, change{consumer, provider, want})
					break
				}
			}
		}
		e.mu.Unlock()

		for _, c := range changes {
			if e.shuttingDown.Load() {
				break
			}
			e.logf(c.consumer, "%s switched to %s: restarting", c.provider, c.target)
			c := c
			e.wg.Add(1)
			go func() {
				defer e.wg.Done()
				if err := e.Restart(c.consumer); err != nil {
					e.mu.Lock()
					delete(e.switching, c.consumer)
					e.mu.Unlock()
				}
			}()
		}

		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// needs reports whether from reaches to through depends_on or uses, i.e.
// whether waiting on from before starting to could deadlock.
func (e *Engine) needs(from, to string) bool {
	seen := map[string]bool{}
	var walk func(string) bool
	walk = func(n string) bool {
		if n == to {
			return true
		}
		if seen[n] {
			return false
		}
		seen[n] = true
		svc := e.services[n]
		for _, next := range append(append([]string{}, svc.DependsOn...), svc.Uses...) {
			if walk(next) {
				return true
			}
		}
		return false
	}
	return walk(from)
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
