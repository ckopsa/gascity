---
title: "Nomad Agent Deployment"
---


> Last verified against code: 2026-05-28

Operator-facing companion to [nomad-runtime.md](nomad-runtime.md). That
document describes how the Nomad provider is built; this one describes
what an operator needs to do to actually run an agent on a Nomad
cluster.

## 1. Prerequisites

Before you can declare `provider = "nomad"` on a session template and
expect an alloc to come up, the following must already be in place:

1. **A reachable Nomad cluster.** The controller talks to it through the
   HashiCorp `nomad/api` client; it needs `NOMAD_ADDR` set to an HTTP
   endpoint that resolves from where `gc` is running. If `NOMAD_ADDR` is
   unset, `nomad.NewProvider` fails early — `api.DefaultConfig` would
   silently fall back to `127.0.0.1:4646`, which is rarely what you want.
2. **A Dolt server reachable from inside the cluster.** Agents read and
   write beads through it. Two registration styles are supported:
   Consul-style DNS (default `dolt.service.consul:3307`) or native Nomad
   services (see §7).
3. **An agent container image** published somewhere every Nomad client
   that might receive the alloc can pull from. See §4 for what must be
   in it.
4. **Docker driver enabled** on the Nomad clients. The job spec uses
   `driver = "docker"` with a `tty`/`interactive` config and an
   `alloc/workspace` bind mount; clients without the docker driver will
   fail placement.
5. **Network egress** from the alloc to wherever Claude (or whatever
   agent transport you use) terminates. This isn't gascity-specific, but
   it's the #1 thing operators forget when the cluster is firewalled.

## 2. Selecting the Nomad provider

Set the session provider in `city.toml`:

```toml
[workspace]
name = "my-nomad-city"
provider = "claude"

[session]
provider = "nomad"

# Optional — see §3 on why these are not yet the active surface.
[session.nomad]
image       = "ghcr.io/example/gc-agent:latest"
namespace   = "gc"
datacenters = ["dc1"]
```

Or override at startup with `GC_SESSION=nomad`. The provider is selected
in
[`cmd/gc/providers.go`](https://github.com/gastownhall/gascity/blob/main/cmd/gc/providers.go)'s
`newSessionProviderByName`.

### Per-agent override via `named_session`

A named session can pin its own `provider` (and the rest of the
[`SessionConfig`](https://github.com/gastownhall/gascity/blob/main/internal/config/config.go)
block) so one agent runs on Nomad while the city default stays on tmux
(or vice versa):

```toml
[session]
provider = "tmux"

[[named_session]]
template = "dog"
mode = "always"

[named_session.session]
provider = "nomad"
```

At runtime the city's session provider is a [`sessionmux.Provider`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/sessionmux/sessionmux.go)
that routes per session name: sessions with an override dispatch to a
dedicated backend instance (one shared instance per distinct override
provider), all other sessions fall through to the city-level default.
Precedence: `GC_SESSION` env > `[named_session.session].provider` >
`[session].provider`.

When you change a `[named_session.session]` override and reload
(`gc reload` or signal the supervisor), only the affected sessions
drain — agents on the city default keep running uninterrupted.

## 3. Configuration: env vars are the active surface

The `[session.nomad]` TOML block in
[`internal/config/config.go`](https://github.com/gastownhall/gascity/blob/main/internal/config/config.go)
(`NomadConfig`) exists for documentation and forward-compatibility.
**Today, `nomad.NewProvider` reads configuration exclusively from
environment variables** — the TOML values are not plumbed through to the
provider. That means:

- Treat the TOML block as a checklist of fields the cluster cares about,
  but set the actual values via `GC_NOMAD_*` env vars on the controller
  process.
- `NOMAD_*` env vars (consumed by the underlying SDK's
  `api.DefaultConfig`) supply the client connection;
  `GC_NOMAD_*` env vars supply job-spec details. There is no precedence
  conflict because each variable has exactly one consumer.
- The full env-var table — `NOMAD_ADDR`, `GC_NOMAD_NAMESPACE`,
  `GC_NOMAD_IMAGE`, `GC_NOMAD_CPU_MHZ`, `GC_NOMAD_DOLT_*`, etc. — lives
  in [nomad-runtime.md](nomad-runtime.md#configuration). Refer to it
  rather than duplicating the list here.

If you set `[session.nomad]` and notice no effect, the env var is what's
missing. (When the TOML→provider plumbing lands, this section will be
updated to describe the actual precedence rules.)

## 4. Image requirements

The agent image is invoked as `/bin/sh -c "<entrypoint>"` and is
expected to behave like the K8s agent image. At minimum it must contain:

- `bash`, `sh`, `tmux`, `python3`, `git`, `curl`, `jq`, `procps`,
  `sudo`, `ca-certificates`
- the `gc` and `bd` binaries on `$PATH`
- `tar` (used by the controller for staging files into the alloc)
- whatever runtime the agent itself needs (e.g. Claude Code, `gh`)
- a non-root user (the controller's reference image uses `gcagent`); if
  `LINUX_USERNAME` is set on the session, the entrypoint creates that
  user at runtime and `useradd`/`sudo` must be available

The reference Dockerfiles under
[`contrib/k8s/`](https://github.com/gastownhall/gascity/tree/main/contrib/k8s) —
`Dockerfile.base` and `Dockerfile.agent` — produce an image that works
under both K8s and Nomad without modification. There is no separate
`contrib/nomad/` Dockerfile because the entrypoint shape is identical.

The job spec sets `force_pull = true` on the docker driver, so a freshly
pushed image is picked up on the next alloc start without manual cache
busting on clients.

## 5. Credentials projection

The K8s provider mounts a `claude-credentials` Secret at
`/tmp/claude-secret`; the entrypoint copies it into the dynamic user's
`$HOME/.claude` before launching tmux. The Nomad provider does the same
copy but reads from `/secrets/claude/`, which is the standard
`$NOMAD_SECRETS_DIR` location for files rendered by Nomad's
`template { }` blocks.

In code, the controller exposes a `secretTemplates []*api.Template`
field on `nomad.Provider` and any non-empty entries are attached to the
main task in
[`internal/runtime/nomad/job.go`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/job.go).
Each template renders a `nomadVar` source into a path under
`secrets/`, optionally as env (`Envvars = true`):

```hcl
template {
  data = <<EOH
{{ with nomadVar "secrets/agents/claude" }}{{ .credentials }}{{ end }}
EOH
  destination = "secrets/claude/.credentials.json"
}
```

**Status today:** the field is wired through `buildJob` and exercised by
unit tests (see
[`TestBuildJob_SecretTemplatesAttached`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/job_test.go)),
but `NewProvider` does not yet populate it from env vars or TOML, so
there is no operator-facing way to declare a credential mount. Operators
who need credentials in allocs today have three workarounds:

1. Bake credentials into the image (acceptable for non-secret config,
   never for tokens).
2. Pre-populate `nomadVar` entries and add the templates via a custom
   provider wrapper that sets `secretTemplates` before invoking the
   provider.
3. Use `session.pre_start` commands to fetch credentials at runtime
   (e.g. `vault` or `pass`), at the cost of extra image dependencies.

A first-class `GC_NOMAD_SECRET_TEMPLATES` env-var (or `[session.nomad]`
TOML key) is the obvious next step; track that work before recommending
this provider to anyone with strict secret-handling requirements.

## 6. Repo access: what gets staged into the alloc

The controller stages files into the alloc through a prestart task
(`name = "stage"`, `lifecycle.hook = "prestart"`) that blocks the main
agent task on a `/workspace/.gc-ready` sentinel.
[`internal/runtime/nomad/staging.go`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/staging.go)'s
`stageFiles` does tar-over-`nomad alloc exec` for each input:

| Source | Destination | Notes |
|---|---|---|
| `cfg.WorkDir` (the rig's working directory) | `/workspace[/<rel>]` | Only staged when it differs from the controller's `GC_CITY`. Skipped if WorkDir is empty or equals the city root. |
| Pack overlays + the session's `OverlayDir` | `/workspace` | Filtered through `runtime.OverlayProviderNames` — only the provider slots that match the agent's launch provider are copied. |
| `cfg.CopyFiles` entries | `/workspace/<rel_dst>` | One-shot tarball per entry. Missing sources are skipped silently. |
| `<work_dir>/AGENTS.md` | preserved in the staged overlay | Seeded before overlay-staging so pack overlays can layer on top. |

What **doesn't** get staged:

- The entire `GC_CITY` tree — only the rig WorkDir gets tarred, not the
  whole city. Agents that need access to other rigs' files must use
  `copy_files` explicitly.
- `.git` directories from arbitrary controller paths — `tarDir` walks
  the source verbatim, so if you stage a directory with a `.git` you
  get a `.git`. Most operators want this filtered; today it isn't.
- Symlink targets outside the source dir — symlinks are dereferenced
  via `EvalSymlinks` and broken symlinks are silently dropped.
- Sockets, named pipes, and device files (silently skipped by the tar
  walker).

The prestart task lives on the same alloc dir as the main task
(`docker volumes = ["alloc/workspace:/workspace"]`), so once staging
touches `/workspace/.gc-ready` the main task's `while [ ! -f ... ]`
loop exits and the entrypoint takes over.

**Prebaked mode.** If `GC_NOMAD_PREBAKED=true`, the controller does
not register the prestart task at all and assumes the image already
contains the city tree at `/workspace`. Use this with images built by
`gc build-image <city>`, which produces a snapshot suitable for direct
boot.

## 7. Dolt connectivity

Every alloc consumes `GC_DOLT_HOST` and `GC_DOLT_PORT` from its env
(plus `BEADS_DOLT_SERVER_HOST` / `BEADS_DOLT_SERVER_PORT`, the names
`bd` reads). Two ways to fill those values, mutually exclusive:

### Static host/port (Consul or fixed DNS)

Default. Set `GC_NOMAD_DOLT_HOST` and `GC_NOMAD_DOLT_PORT` (both
required if either is set; partial config is rejected at
`NewProvider`). The controller projects these values directly into the
alloc env.

```bash
export GC_NOMAD_DOLT_HOST=dolt.service.consul
export GC_NOMAD_DOLT_PORT=3307
```

Defaults are `dolt.service.consul` / `3307`, matching the K8s
provider's behavior on Consul-integrated clusters.

### Native Nomad service discovery

For clusters that register Dolt with Nomad's `provider = "nomad"`
service backend (no Consul), set `GC_NOMAD_DOLT_SERVICE` to the service
name:

```bash
export GC_NOMAD_DOLT_SERVICE=dolt
```

The controller does **not** project `GC_DOLT_HOST` / `GC_DOLT_PORT`
statically. Instead, `buildJob` attaches a `template { }` block to the
main task that renders the host and port from a `nomadService` lookup
into `secrets/dolt.env`, sourced as env (`Envvars = true`):

```hcl
template {
  data = <<EOH
GC_DOLT_HOST="{{ range nomadService "dolt" }}{{ .Address }}{{ end }}"
GC_DOLT_PORT="{{ range nomadService "dolt" }}{{ .Port }}{{ end }}"
EOH
  destination = "secrets/dolt.env"
  env         = true
}
```

The agent task sees `GC_DOLT_HOST` / `GC_DOLT_PORT` exactly as if they
had been projected statically. Setting `GC_NOMAD_DOLT_SERVICE` together
with either of the static vars is rejected at `NewProvider` time.

### Sanity-check before scheduling agents

Once the env is set, register the controller, start a single throwaway
session, and `bd list` from inside the alloc:

```bash
nomad alloc exec -task agent <alloc-id> bd list
```

If that fails with a connection error, the misconfiguration is in the
in-cluster Dolt alias — not in gascity.

## 8. Troubleshooting

Failures from `Start` are wrapped with the session name and a stage
hint; the prefix tells you which step blew up.

| Symptom (controller log) | Cause | Where to look |
|---|---|---|
| `starting session "...": image is required` | `GC_NOMAD_IMAGE` is unset and no image was supplied through the runtime config. | Set the env var; `[session.nomad] image = ` alone won't take effect today (§3). |
| `registering job for session "...": ...` | The Nomad API rejected the job spec — usually ACL, namespace, or schema. | `nomad job validate` on the rendered spec; check `NOMAD_TOKEN` and `GC_NOMAD_NAMESPACE`. |
| `waiting for alloc placement for session "...": no alloc placed for job <id> after 2m0s` | The scheduler couldn't place the alloc within 120s. | `nomad job status <id>` and `nomad eval status <eval-id>` will show the placement failures — typically resource exhaustion, datacenter mismatch, or driver missing. |
| `waiting for agent task in alloc <id>: agent task failed` | The main task started but exited non-zero. | `nomad alloc logs -task agent <id>` for the entrypoint output. Common causes: image missing `tmux`, `LINUX_USERNAME` set but `useradd`/`sudo` absent, or the credential-copy step failing in a way that hides the real error. |
| `waiting for tmux in alloc <id>: tmux session not ready after 1m0s` | The main task is running but tmux didn't come up. | Exec in and look at the entrypoint state: `nomad alloc exec -task agent <id> sh -c 'ls -la /workspace; tmux ls; cat /tmp/agent-output.log'`. |
| `ErrSessionInitializing` | Race: a previous start is still inside the 240s startup grace period. | Wait or `gc agents drain <name>` to force a clean restart. |
| `ErrSessionExists` | An alloc is already running with a live tmux for this session name. | Intentional — the provider refuses to clobber a healthy session. |
| Image pull failures during `Start` | The image isn't reachable from the Nomad client that got the alloc. | Inspect `nomad alloc status <id>`; if the registry needs auth, configure docker `auth` on the client or use a `docker.auth` plugin config. `force_pull = true` is set, so cached digests aren't the issue. |
| Bead writes fail inside the alloc | `GC_DOLT_HOST` / `GC_DOLT_PORT` are not reaching the alloc, or the in-cluster Dolt server is unreachable. | `nomad alloc exec` and `env | grep DOLT` — empty values mean the template (service-discovery mode) failed to render, or the static `GC_NOMAD_DOLT_*` env on the controller is missing. |

Two further habits worth establishing:

- **Always check both alloc and job state on a failure.** `nomad job
  status <id>` shows scheduling decisions; `nomad alloc status <id>`
  shows what the client actually did. The controller error message
  rarely tells you which side broke.
- **`pipe-pane` writes the tmux pane to `/tmp/agent-output.log` inside
  the alloc.** When the agent is up but misbehaving, that file (rather
  than `nomad alloc logs`) usually has the most useful trace.

## See Also

- [Nomad Runtime](nomad-runtime.md) — architecture-focused companion;
  env-var table and K8s-to-Nomad mapping live there
- [`internal/runtime/nomad/provider.go`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/provider.go) — `NewProvider` source of truth for env-var consumption
- [`internal/runtime/nomad/job.go`](https://github.com/gastownhall/gascity/blob/main/internal/runtime/nomad/job.go) — job spec builder including the `template { }` blocks for credentials and Dolt service discovery
- [`contrib/k8s/Dockerfile.base`](https://github.com/gastownhall/gascity/blob/main/contrib/k8s/Dockerfile.base) — reference image dependency list (works under Nomad unchanged)
