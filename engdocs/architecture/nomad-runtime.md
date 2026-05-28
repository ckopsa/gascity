---
title: "Nomad Runtime"
---


> Last verified against code: 2026-05-28

## Summary

The Nomad runtime provider runs agent sessions as Nomad allocations
instead of K8s pods or local tmux panes. It implements the same
[`runtime.Provider`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/runtime.go)
interface as the [K8s](https://github.com/gastownhall/gascity/tree/main/internal/runtime/k8s/)
provider — `Start`, `Stop`, `Peek`, `Nudge`, etc. — by mapping each
session to a single per-session Nomad job containing one agent task.
Provider plumbing is symmetric with K8s: kubeconfig becomes `NOMAD_ADDR`,
namespace + image become Nomad equivalents, Secret env mounts become
nomadVar-driven template blocks, and `kubectl exec` becomes
`nomad alloc exec`.

The provider lives in
[`internal/runtime/nomad/`](https://github.com/gastownhall/gascity/tree/main/internal/runtime/nomad/):
- `provider.go` — the 18 Provider methods and the `NewProvider` env loader
- `job.go` — Nomad job spec builder (the analog of `k8s/pod.go`)
- `ops.go` — the thin Nomad HTTP API wrapper used for testability
- `exec.go`, `staging.go`, `liveness.go`, `name.go` — supporting building blocks

## Selecting the Provider

Set `session.provider = "nomad"` in `city.toml`, or pass
`GC_SESSION=nomad` at startup. The selection happens in
[`cmd/gc/providers.go`](https://github.com/gastownhall/gascity/blob/main/cmd/gc/providers.go)
in `newSessionProviderByName`, alongside the existing `"k8s"` case.

```toml
[session]
provider = "nomad"

[session.nomad]
image = "ghcr.io/example/gc-agent:latest"
namespace = "gc"
datacenters = ["dc1"]
```

## Configuration

`nomad.NewProvider` is env-driven (matching `k8s.NewProvider`). The
`[session.nomad]` TOML schema in
[`internal/config/config.go`](https://github.com/gastownhall/gascity/blob/main/internal/config/config.go)
exists for documentation and forward compatibility; the active configuration
surface today is environment variables.

### Cluster Connection

Read by `api.DefaultConfig` (HashiCorp's Nomad SDK):

| Env var          | Required | Description |
|------------------|----------|-------------|
| `NOMAD_ADDR`     | yes      | Nomad HTTP endpoint, e.g. `http://nomad.service.consul:4646` |
| `NOMAD_TOKEN`    | no       | ACL token |
| `NOMAD_NAMESPACE`| no       | Client-side default namespace; used as a fallback for the job-spec namespace |
| `NOMAD_REGION`   | no       | Client-side region; used as a fallback for the job-spec region |

`NewProvider` returns an error early if `NOMAD_ADDR` is unset — without
it, `api.DefaultConfig` silently falls back to `127.0.0.1:4646`, which is
almost never what an operator wants.

### Job Scheduling

| Env var                 | Default                              | Description |
|-------------------------|--------------------------------------|-------------|
| `GC_NOMAD_NAMESPACE`    | `NOMAD_NAMESPACE` → `default`         | Namespace for submitted jobs |
| `GC_NOMAD_REGION`       | `NOMAD_REGION` → `global`             | Region for submitted jobs |
| `GC_NOMAD_DATACENTERS`  | `*`                                   | Comma-separated datacenter list |
| `GC_NOMAD_IMAGE`        | (required at `Start` time)            | Container image |
| `GC_NOMAD_PRIORITY`     | `50`                                  | Job priority (1-100) |

### Resources

| Env var               | Default | Description |
|-----------------------|---------|-------------|
| `GC_NOMAD_CPU_MHZ`    | `500`   | Main task CPU reservation in MHz |
| `GC_NOMAD_MEMORY_MB`  | `1024`  | Main task memory in MB |
| `GC_NOMAD_DISK_MB`    | `1024`  | Ephemeral disk size in MB |

CPU is expressed in MHz (Nomad's native unit) and memory in MB. The
K8s-style `500m` / `1Gi` strings on `K8sConfig` do not apply — Nomad
allocations sidestep the cgroup-share translation entirely.

### Behavior

| Env var                 | Default | Description |
|-------------------------|---------|-------------|
| `GC_NOMAD_PREBAKED`     | `false` | When `true`, skip workspace staging + the prestart sync task. Use with images that already contain the city tree under `/workspace`. |
| `GC_NOMAD_KILL_TIMEOUT` | `15s`   | Grace period between `SIGINT` and `SIGKILL` (duration string). |

### Managed Dolt Alias

The provider makes `GC_DOLT_HOST` / `GC_DOLT_PORT` available to each alloc
so agents inside the cluster reach the central Dolt server through a
stable in-cluster name. Two mutually exclusive modes:

#### Static host/port (default)

The controller projects the host and port directly into the alloc env.
Suitable when the cluster registers Dolt with Consul or uses a fixed
hostname.

| Env var              | Default                | Description |
|----------------------|------------------------|-------------|
| `GC_NOMAD_DOLT_HOST` | `dolt.service.consul`  | In-cluster Dolt host |
| `GC_NOMAD_DOLT_PORT` | `3307`                 | In-cluster Dolt port |

Both must be set if either is set — partial configuration is rejected at
`NewProvider` time so the misconfiguration surfaces before any alloc is
scheduled.

#### Native Nomad service discovery

For clusters that register Dolt with Nomad's `provider = "nomad"` service
backend rather than Consul, `GC_NOMAD_DOLT_SERVICE` names the service.
The provider does not project static `GC_DOLT_HOST` / `GC_DOLT_PORT` env
vars on the controller side; instead it attaches a Nomad `template { }`
block to the main task that renders the host and port from a
`nomadService` lookup into `secrets/dolt.env`:

```
GC_DOLT_HOST="{{ range nomadService "<name>" }}{{ .Address }}{{ end }}"
GC_DOLT_PORT="{{ range nomadService "<name>" }}{{ .Port }}{{ end }}"
```

The template is sourced as env (`Envvars = true`), so the agent task sees
`GC_DOLT_HOST` / `GC_DOLT_PORT` in its environment exactly as if they had
been projected statically.

| Env var                 | Default | Description |
|-------------------------|---------|-------------|
| `GC_NOMAD_DOLT_SERVICE` | (unset) | Nomad service name resolved at alloc-start time via `nomadService`. Mutually exclusive with `GC_NOMAD_DOLT_HOST` / `GC_NOMAD_DOLT_PORT`. |

Setting `GC_NOMAD_DOLT_SERVICE` together with either of the static vars
is rejected at `NewProvider` time.

### Optional Service Registration

| Env var                | Default | Description |
|------------------------|---------|-------------|
| `GC_NOMAD_SERVICE_NAME`| (unset) | If non-empty, register a Nomad service for the alloc so the dashboard can discover allocs without scanning every job. |
| `GC_NOMAD_SERVICE_TAGS`| (unset) | Comma-separated tags appended after the implicit `gc-agent` tag. |

### Claude Credentials Projection

Agents need `~/.claude/.credentials.json` populated so the `claude` CLI can
authenticate. The Nomad provider mirrors the K8s `claude-credentials`
Secret mount via a Nomad variable + template:

| Env var                          | Default | Description |
|----------------------------------|---------|-------------|
| `GC_NOMAD_CLAUDE_CREDENTIALS_VAR`| (unset) | Nomad variable path holding the credentials. When set, attaches a template that renders the variable's `credentials_json` item into `secrets/claude/.credentials.json`. |

The template uses `nomadVar` with a `with` guard so a missing variable
renders empty instead of blocking placement:

```
{{ with nomadVar "<path>" }}{{ .credentials_json }}{{ end }}
```

The agent entrypoint's `credCopy` step then copies
`/secrets/claude/.` into `$HOME/.claude/` at task start (same path-shape
as the K8s `/tmp/claude-secret` mount).

#### Seeding

Before starting the first agent, seed the variable from the bootstrap host:

```
nomad var put <path> credentials_json=@~/.claude/.credentials.json
```

A common layout is one shared variable for all agents
(`GC_NOMAD_CLAUDE_CREDENTIALS_VAR=nomad/jobs/agents/claude`); per-job
variables also work if you want ACL-scoped access per agent name.

## Mapping to K8s Concepts

| K8s                          | Nomad equivalent |
|------------------------------|------------------|
| Pod (single container)       | Job → TaskGroup → Task `agent` |
| Init container               | Task `stage` with prestart lifecycle hook |
| EmptyDir volume              | Alloc dir shared via docker `volumes = ["alloc/workspace:/workspace"]` |
| Secret env mount             | Template block with `nomadVar` source |
| Labels + Annotations         | Job/TaskGroup/Task Meta |
| `requests` / `limits`        | `Resources.CPU` (MHz) / `Resources.MemoryMB` |
| `kubectl exec`               | `nomad alloc exec` (via the api client's `Exec`) |
| `kubectl logs`               | `/v1/client/fs/logs/:alloc_id` |
| Watch                        | Blocking query with `WaitIndex` |

## See Also

- [Session](session.md) — the primitive `runtime.Provider` contract this implementation satisfies
- [`internal/runtime/nomad/provider.go`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/provider.go) — `NewProvider` source + env-var documentation
- [`internal/runtime/nomad/job.go`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/job.go) — job spec builder and K8s→Nomad mapping notes
