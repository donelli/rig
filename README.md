# rig

A Tilt.dev-style local dev orchestrator, without the Docker dependency.
Define services (one-shot setup commands or long-running processes) in
plain YAML, wire up a dependency graph, add readiness probes, and run
everything with one command.

The engine never links against Docker's API or daemon socket. If a service
happens to run `docker compose up <name>`, that's just a normal `serve_cmd` —
identical in every way to a service that runs a bash script or a binary.

## Status: v1 (MVP)

Implemented:
- YAML config, with `include:` for splitting large configs into files, and
  `text/template` preprocessing (`{{env "FOO"}}`, `{{if}}`, `{{range}}`)
- Dependency graph (`depends_on`) with cycle detection
- One-shot (`cmd`) and long-running (`serve_cmd`) services
- `max_parallel_updates` — caps concurrent service startups
- `auto_init: false` — manual services, started via `trigger <name>` in the
  `up` REPL or the dashboard. Triggering a service also triggers the manual
  services it depends on, and a service waiting on an untriggered manual one
  shows as manual too
- Readiness probes: `http`, `tcp`, `exec`, with initial delay / period /
  timeout / success threshold
- Process supervision: own process group, graceful stop (SIGTERM on
  Unix / CTRL_BREAK_EVENT on Windows) → grace period → hard kill (SIGKILL /
  TerminateProcess) on shutdown, crash detection after a service goes
  healthy, and failure as soon as a process exits before its readiness
  probe passes
- Recovery: a service blocked by a failed dependency starts on its own once
  that dependency is restarted and healthy
- `rig check` / `rig up`, minimal stdin REPL (`ps`, `trigger <name>`,
  `restart <name>`, `stop <name>`, `quit`)
- Web dashboard on :7190 with live logs and status. While it's on, the
  terminal only reports failures; `-logs` (or `-no-ui`) prints the full log
  and status stream there too
- `rig up rig.yaml api web` starts only the named services and their
  dependencies; everything else waits for `trigger <name>`
- `provides` / `uses`: a service that uses another gets its local env while
  it runs, a fallback (e.g. staging) otherwise, and is restarted when that
  changes (see [Local or fallback](#local-or-fallback-provides--uses))

Not yet implemented (see Roadmap):
- File-watch-triggered re-run/restart (`deps: [...]` is parsed but inert)
- Restart policies
- TUI (bubbletea) — `up` currently prints a flat log stream instead
- Web dashboard

## Platforms

Linux, macOS, and Windows natively. The `internal/supervisor` package has a
small OS-specific file for each: `supervisor_unix.go` (process groups +
SIGTERM/SIGKILL) and `supervisor_windows.go` (process groups +
CTRL_BREAK_EVENT, falling back to a hard kill). Everything else in the
engine is platform-independent.

## Quick start

```bash
go mod tidy
go run ./cmd/rig check examples/rig.yaml
go run ./cmd/rig up examples/rig.yaml
go run ./cmd/rig up examples/rig.yaml frontend   # frontend + its dependencies only
```

## Config reference

```yaml
settings:
  max_parallel_updates: 5   # concurrent service startups; default 5

include:
  - trowel.yaml              # paths relative to this file
  - flatbed.yaml

services:
  - name: my-service
    cmd: bash ./scripts/setup.sh        # one-shot; exactly one of cmd / serve_cmd
    serve_cmd: bash ./scripts/run.sh    # long-running
    dir: ./some/subdir                  # working directory (default: rig's cwd)
    env:
      FOO: bar                          # merged over the inherited environment
    labels: [backend]                   # free-form grouping tags
    depends_on: [other-service]         # must all reach a successful terminal state first
    auto_init: false                    # default true; false = wait for a manual trigger
    deps: [./some/watched/path]         # parsed, not yet wired to a watcher (roadmap)
    provides:                           # env handed to the services that `uses` this one
      MY_SERVICE_URL:
        local: http://localhost:8080    # while this service is healthy
        fallback: https://my-service.staging.example.com  # otherwise; empty = unset
    uses: [other-service]               # soft link: take its `provides` env, never wait on or start it
    readiness:                          # only meaningful for serve_cmd
      http:
        port: 8080
        path: /health
      # or: tcp: { port: 8080 }
      # or: exec: { cmd: ["curl", "-f", "http://localhost:8080/health"] }
      initial_delay: 3s
      period: 5s
      timeout: 2s
      success_threshold: 1
```

Commands run as a plain argv via `os/exec` — never through a shell. Write
`bash ./script.sh` or `sh -c "a | b"` explicitly when you need shell
features; there's no implicit shell wrapping or quoting footgun.

## Local or fallback (`provides` / `uses`)

For microservices that are sometimes run locally and sometimes not: the
provider declares the env its callers need, with a local and a fallback
value, and each caller lists it under `uses`.

```yaml
- name: memory
  serve_cmd: ./run-memory.sh
  auto_init: false
  provides:
    MEMORY_SERVICE_URL:
      local: http://localhost:8090
      fallback: https://memory.staging.example.com
    MEMORY_SERVICE_API_KEY:
      local: local-memory-key
      fallback: '{{env "STAGING_MEMORY_KEY"}}'   # keep secrets out of the file

- name: api
  serve_cmd: ./run-api.sh
  uses: [memory]
```

- When `api` starts, it gets the `local` values if `memory` is healthy and the
  `fallback` values otherwise (manual, stopped, failed or blocked). An empty
  value leaves the var unset.
- If `memory` is about to start, starting or stopping, `api` waits for it to
  settle first, so it doesn't boot on the fallback only to restart a moment
  later. It never waits on a provider that needs it back (through
  `depends_on` or `uses`), so services that use each other still start.
- When `memory` becomes healthy, or stops or fails after that, every running
  `serve_cmd` service that uses it is restarted onto the other values.
- Unlike `depends_on`, `uses` doesn't order startup or trigger the provider.
- A service's own `env` wins over what it gets from `uses`.
- Each start logs `using memory: local` (or `fallback`) in the service's log,
  and `ps` shows it in the USES column.
- `rig check` rejects a `uses` of an unknown service or one without
  `provides`, a `provides` entry without `local`, and two providers giving
  the same var to one service.

## Package layout

```
cmd/rig/          CLI entrypoint
internal/
  config/              YAML loading, include resolution, template preprocessing, validation
  graph/                dependency DAG, topological order, cycle detection
  engine/               scheduler: dep-waiting, manual triggers, semaphore, lifecycle
  resource/             argv parsing for cmd/serve_cmd strings
  probe/                http/tcp/exec readiness checks + polling
  supervisor/           process start/stop (process-group signals), log capture
  bus/                  pub/sub event stream (status + log lines) feeding the CLI/TUI
```

## Roadmap

1. File watching (`fsnotify`) wired to `deps: [...]` — re-run `cmd`
   services, restart `serve_cmd` services, on change
2. Restart policies (`on-failure` / `always` / `never`)
3. bubbletea TUI replacing the stdin REPL: resource tree, live per-service
   logs, label filter, trigger keybind
4. Web dashboard over the same `bus.Bus` event stream
