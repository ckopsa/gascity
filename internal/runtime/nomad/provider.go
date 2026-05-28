package nomad

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"

	"github.com/gastownhall/gascity/internal/runtime"
)

// Compile-time interface check.
var _ runtime.Provider = (*Provider)(nil)

// startupGracePeriod mirrors k8s.startupGracePeriod: a running alloc with a
// dead tmux is treated as "still initializing" up to this many seconds since
// alloc creation, beyond which it's stale and will be recreated.
const startupGracePeriod = 240 * time.Second

// defaultClaudePassCliVault is the Proton Pass vault name the agent entrypoint
// uses when GC_NOMAD_CLAUDE_PASS_CLI_VAULT is unset. Operators who stage their
// claude credentials in a different vault must override this via env or the
// matching NomadConfig field.
const defaultClaudePassCliVault = "agents"

// defaultClaudePassCliItem is the Proton Pass item title under which the
// claude credentials JSON lives, fetched via the `credentials` field on the
// item by the in-alloc entrypoint.
const defaultClaudePassCliItem = "claude-credentials"

// Provider holds the parsed configuration for a Nomad runtime provider. The
// 18 Provider interface methods (Start, Stop, IsRunning, ...) all delegate to
// the building blocks established in earlier tickets: nomadOps for the API,
// execCapture for tmux commands, watchAlloc for state polling, and stageFiles
// for prestart workspace staging.
type Provider struct {
	ops nomadOps

	// Cluster scheduling targets.
	region      string
	datacenters []string
	namespace   string
	nodePool    string
	jobPriority int

	// Workload image (required by buildJob).
	image string

	// Resource defaults applied to the main task. CPU is expressed in MHz —
	// Nomad's native unit — and memory in MB so values match the docker
	// driver's expectations. The K8s "500m" / "1Gi" style is converted in
	// the env-loading layer (le-nno1.8), not here.
	cpuMHz   int
	memoryMB int
	diskMB   int

	// prebaked skips workspace staging and the prestart synchronization
	// task when set, matching the K8s provider's prebaked semantics.
	prebaked bool

	// Managed Dolt alias for in-cluster pods. Mirrors the K8s
	// managedServiceHost/Port fields so the same env-projection helpers
	// produce a Nomad-compatible alias.
	//
	// Mutually exclusive with doltServiceName: when the service name is
	// set, these are empty and the Dolt host/port are rendered into the
	// alloc at start time via a Nomad template instead of being projected
	// statically by the controller.
	managedDoltHost string
	managedDoltPort string

	// doltServiceName, when non-empty, names a Nomad service that the
	// alloc resolves at start time via `nomadService` in a template block.
	// The rendered file is sourced as env (Envvars=true) so the agent task
	// still observes GC_DOLT_HOST / GC_DOLT_PORT in its environment.
	doltServiceName string

	// secretTemplates lists nomadVar-driven Template blocks attached to the
	// main task. Each template can render to an env-file (Envvars=true) or
	// a regular file in the task's $NOMAD_SECRETS_DIR. Provider config is
	// responsible for constructing these from external state; buildJob just
	// attaches them.
	secretTemplates []*api.Template

	// claudeCredentialsVar names the Nomad variable holding the claude CLI
	// credentials, e.g. "nomad/jobs/agents/claude" or "secrets/claude". The
	// variable is expected to carry a single item `credentials_json` whose
	// value is the verbatim ~/.claude/.credentials.json content. When non-empty,
	// NewProvider attaches a template that renders the item into
	// secrets/claude/.credentials.json — buildAgentEntrypoint's credCopy step
	// then copies it into $HOME/.claude/ at task start.
	//
	// Mutually exclusive with claudePassCliPATVar.
	claudeCredentialsVar string

	// claudePassCliPATVar names the Nomad variable holding a Proton Pass
	// Personal Access Token. The variable is expected to carry an item `pat`
	// whose value is the verbatim PAT string. When non-empty, NewProvider
	// attaches a template that renders the PAT as
	// PROTON_PASS_PERSONAL_ACCESS_TOKEN in the agent task's environment
	// (Envvars=true), and buildJob also projects static env vars
	// PROTON_PASS_KEY_PROVIDER=fs and PROTON_PASS_SESSION_DIR=/tmp/pass-agent-<session>
	// so the in-alloc agent can use pass-cli to fetch Claude credentials at
	// startup instead of receiving them pre-staged.
	//
	// Mutually exclusive with claudeCredentialsVar.
	claudePassCliPATVar string

	// claudePassCliVault and claudePassCliItem are the Proton Pass vault name
	// and item title the in-alloc entrypoint passes to
	// `pass-cli item view --vault-name <vault> --item-title <item> --field credentials`
	// when PROTON_PASS_PERSONAL_ACCESS_TOKEN is set at runtime. Always populated
	// (with defaults defaultClaudePassCliVault / defaultClaudePassCliItem) so the
	// entrypoint shell command is well-formed even when pass-cli mode is off.
	claudePassCliVault string
	claudePassCliItem  string

	// Optional service registration via Nomad's native provider (the K8s
	// provider relies on labels + listPods; Nomad services give equivalent
	// dashboard-side discovery without per-alloc HTTP polling).
	serviceName string
	serviceTags []string

	// killTimeout is propagated to the main task. Nomad kill_timeout
	// controls the grace period between SIGINT and SIGKILL.
	killTimeout time.Duration

	// postStartSettle is the wait between tmux-up and post-start liveness
	// re-check. Matches k8s.postStartSettle (3s by default in production,
	// 0 in tests to skip the sleep).
	postStartSettle time.Duration

	stderr io.Writer
}

// NewProvider creates a Nomad session provider. The address and token args
// (sourced from NomadConfig in city.toml) configure the cluster connection;
// the rest of the configuration is read from environment variables.
//
// Cluster connection (consumed by api.DefaultConfig via newRealNomadOps):
//   - address arg / NOMAD_ADDR — Nomad HTTP endpoint (required; env wins,
//     then the address arg; one of them must resolve)
//   - token arg / NOMAD_TOKEN  — ACL token (optional; env wins, then the arg)
//   - NOMAD_NAMESPACE    — default namespace for the API client (optional)
//   - NOMAD_REGION       — region for the API client (optional)
//
// Job scheduling:
//   - GC_NOMAD_NAMESPACE   — namespace for submitted jobs (default: NOMAD_NAMESPACE or "default")
//   - GC_NOMAD_REGION      — region for submitted jobs (default: NOMAD_REGION or "global")
//   - GC_NOMAD_DATACENTERS — comma-separated datacenter list (default: "*")
//   - GC_NOMAD_NODEPOOL    — node pool for scheduling (default: cluster's default pool)
//   - GC_NOMAD_IMAGE       — container image (required for Start)
//   - GC_NOMAD_PRIORITY    — job priority 1-100 (default: 50)
//
// Resources:
//   - GC_NOMAD_CPU_MHZ   — main task CPU reservation in MHz (default: 500)
//   - GC_NOMAD_MEMORY_MB — main task memory in MB (default: 1024)
//   - GC_NOMAD_DISK_MB   — ephemeral disk in MB (default: 1024)
//
// Behavior:
//   - GC_NOMAD_PREBAKED     — "true" skips workspace staging (default: false)
//   - GC_NOMAD_KILL_TIMEOUT — duration between SIGINT and SIGKILL (default: 15s)
//
// Managed Dolt alias (projected into allocs as GC_DOLT_*). Two modes,
// mutually exclusive:
//
// Static host/port (default; uses Consul-style aliases):
//   - GC_NOMAD_DOLT_HOST — in-cluster Dolt host (default: "dolt.service.consul")
//   - GC_NOMAD_DOLT_PORT — in-cluster Dolt port (default: "3307")
//
// Native Nomad service discovery (for clusters that register Dolt with
// Nomad's `provider = "nomad"`):
//   - GC_NOMAD_DOLT_SERVICE — Nomad service name; resolved at alloc-start
//     time via a `nomadService` template that renders GC_DOLT_HOST /
//     GC_DOLT_PORT into secrets/dolt.env. Setting this together with
//     GC_NOMAD_DOLT_HOST or GC_NOMAD_DOLT_PORT is an error.
//
// Optional service registration:
//   - GC_NOMAD_SERVICE_NAME — Nomad service name registered for the alloc
//   - GC_NOMAD_SERVICE_TAGS — comma-separated tags appended after "gc-agent"
//
// Claude credential projection. Two mutually-exclusive modes; setting both
// is rejected at NewProvider time:
//
//   - GC_NOMAD_CLAUDE_CREDENTIALS_VAR — Nomad variable path (e.g.
//     "nomad/jobs/agents/claude") whose `credentials_json` item is rendered
//     into secrets/claude/.credentials.json and copied into $HOME/.claude/
//     by the agent entrypoint. Seed before agent start:
//     nomad var put <path> credentials_json=@~/.claude/.credentials.json
//   - GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR — Nomad variable path whose `pat`
//     item is rendered as PROTON_PASS_PERSONAL_ACCESS_TOKEN in the agent
//     task's env (Envvars=true). Also projects static env vars
//     PROTON_PASS_KEY_PROVIDER=fs and PROTON_PASS_SESSION_DIR=/tmp/pass-agent-<session>.
//     The in-alloc agent uses pass-cli to fetch Claude credentials at
//     startup rather than receiving them pre-staged.
//   - GC_NOMAD_CLAUDE_PASS_CLI_VAULT — Proton Pass vault name the entrypoint
//     reads credentials from (default: "agents"). Only consulted at runtime
//     when PROTON_PASS_PERSONAL_ACCESS_TOKEN is set in the agent env, so an
//     unused default here is harmless.
//   - GC_NOMAD_CLAUDE_PASS_CLI_ITEM — Proton Pass item title holding the
//     claude credentials (default: "claude-credentials"). The entrypoint
//     reads the `credentials` field of this item.
func NewProvider(address, token string) (*Provider, error) {
	ops, err := newRealNomadOps(address, token)
	if err != nil {
		return nil, err
	}

	host, port, service, err := managedNomadDoltAlias()
	if err != nil {
		return nil, err
	}

	namespace := envOrDefault("GC_NOMAD_NAMESPACE", envOrDefault("NOMAD_NAMESPACE", "default"))
	region := envOrDefault("GC_NOMAD_REGION", envOrDefault("NOMAD_REGION", "global"))

	datacenters := []string{"*"}
	if dcs := splitAndTrimEnv("GC_NOMAD_DATACENTERS"); len(dcs) > 0 {
		datacenters = dcs
	}

	priority, err := envIntOrDefault("GC_NOMAD_PRIORITY", 50)
	if err != nil {
		return nil, err
	}
	cpuMHz, err := envIntOrDefault("GC_NOMAD_CPU_MHZ", 500)
	if err != nil {
		return nil, err
	}
	memoryMB, err := envIntOrDefault("GC_NOMAD_MEMORY_MB", 1024)
	if err != nil {
		return nil, err
	}
	diskMB, err := envIntOrDefault("GC_NOMAD_DISK_MB", 1024)
	if err != nil {
		return nil, err
	}

	killTimeout, err := envDurationOrDefault("GC_NOMAD_KILL_TIMEOUT", 15*time.Second)
	if err != nil {
		return nil, err
	}

	claudeVar := strings.TrimSpace(os.Getenv("GC_NOMAD_CLAUDE_CREDENTIALS_VAR"))
	claudePATVar := strings.TrimSpace(os.Getenv("GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR"))
	if claudeVar != "" && claudePATVar != "" {
		return nil, fmt.Errorf("GC_NOMAD_CLAUDE_CREDENTIALS_VAR and GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR are mutually exclusive")
	}

	p := &Provider{
		ops:                  ops,
		region:               region,
		datacenters:          datacenters,
		namespace:            namespace,
		nodePool:             strings.TrimSpace(os.Getenv("GC_NOMAD_NODEPOOL")),
		jobPriority:          priority,
		image:                os.Getenv("GC_NOMAD_IMAGE"),
		cpuMHz:               cpuMHz,
		memoryMB:             memoryMB,
		diskMB:               diskMB,
		prebaked:             os.Getenv("GC_NOMAD_PREBAKED") == "true",
		managedDoltHost:      host,
		managedDoltPort:      port,
		doltServiceName:      service,
		serviceName:          strings.TrimSpace(os.Getenv("GC_NOMAD_SERVICE_NAME")),
		serviceTags:          splitAndTrimEnv("GC_NOMAD_SERVICE_TAGS"),
		killTimeout:          killTimeout,
		postStartSettle:      3 * time.Second,
		stderr:               os.Stderr,
		claudeCredentialsVar: claudeVar,
		claudePassCliPATVar:  claudePATVar,
		claudePassCliVault:   envOrDefault("GC_NOMAD_CLAUDE_PASS_CLI_VAULT", defaultClaudePassCliVault),
		claudePassCliItem:    envOrDefault("GC_NOMAD_CLAUDE_PASS_CLI_ITEM", defaultClaudePassCliItem),
	}
	if claudeVar != "" {
		p.secretTemplates = append(p.secretTemplates, claudeCredentialsTemplate(claudeVar))
	}
	if claudePATVar != "" {
		p.secretTemplates = append(p.secretTemplates, claudePassCliPATTemplate(claudePATVar))
	}
	return p, nil
}

// managedNomadDoltAlias resolves the in-alloc Dolt endpoint configuration
// from env. Two modes:
//
//   - Static: GC_NOMAD_DOLT_HOST / GC_NOMAD_DOLT_PORT, with Consul-style
//     defaults. Returns (host, port, "").
//   - Service discovery: GC_NOMAD_DOLT_SERVICE names a Nomad service.
//     Returns ("", "", service); host/port are rendered into the alloc by
//     a `nomadService` template at start time.
//
// The two modes are mutually exclusive — setting service together with
// host or port is rejected.
func managedNomadDoltAlias() (host, port, service string, err error) {
	host = strings.TrimSpace(os.Getenv("GC_NOMAD_DOLT_HOST"))
	port = strings.TrimSpace(os.Getenv("GC_NOMAD_DOLT_PORT"))
	service = strings.TrimSpace(os.Getenv("GC_NOMAD_DOLT_SERVICE"))

	if service != "" {
		if host != "" || port != "" {
			return "", "", "", fmt.Errorf("GC_NOMAD_DOLT_SERVICE is mutually exclusive with GC_NOMAD_DOLT_HOST and GC_NOMAD_DOLT_PORT")
		}
		return "", "", service, nil
	}

	switch {
	case host == "" && port == "":
		return allocManagedDoltHost, allocManagedDoltPort, "", nil
	case host == "" || port == "":
		return "", "", "", fmt.Errorf("requires both GC_NOMAD_DOLT_HOST and GC_NOMAD_DOLT_PORT when either is set")
	default:
		return host, port, "", nil
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envIntOrDefault(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("parsing %s=%q: %w", key, v, err)
	}
	return n, nil
}

func envDurationOrDefault(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("parsing %s=%q: %w", key, v, err)
	}
	return d, nil
}

// splitAndTrimEnv splits a comma-separated env value into trimmed,
// non-empty entries. Returns nil if the env var is unset or empty.
func splitAndTrimEnv(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// newProviderWithOps returns a *Provider populated with safe defaults for use
// in tests. Mirrors k8s.newProviderWithOps so test code can swap providers
// without rewiring scheduling fields.
func newProviderWithOps(ops nomadOps) *Provider {
	return &Provider{
		ops:                ops,
		region:             "global",
		datacenters:        []string{"*"},
		namespace:          "default",
		jobPriority:        50,
		image:              "test-image:latest",
		cpuMHz:             500,
		memoryMB:           1024,
		diskMB:             1024,
		managedDoltHost:    allocManagedDoltHost,
		managedDoltPort:    allocManagedDoltPort,
		killTimeout:        15 * time.Second,
		stderr:             io.Discard,
		claudePassCliVault: defaultClaudePassCliVault,
		claudePassCliItem:  defaultClaudePassCliItem,
	}
}

// --- Provider interface implementation ---

// Start creates a new Nomad job for the named session and waits for the
// agent task's tmux server to come up. Mirror of k8s.Provider.Start:
//   - If a job already exists with a running alloc + alive tmux → ErrSessionExists.
//   - If running alloc but dead tmux within grace → ErrSessionInitializing.
//   - Otherwise (stale or absent) → purge any leftover job, register fresh.
//   - Wait for alloc placement, run prestart staging if configured, wait for
//     the main task, init city/beads, wait for tmux, run session_setup, do
//     post-start liveness, and send initial nudge.
func (p *Provider) Start(ctx context.Context, name string, cfg runtime.Config) error {
	if p.image == "" {
		return fmt.Errorf("starting session %q: image is required", name)
	}
	jobID := SanitizeJobID(name)

	// Step 1: check for an existing job + handle stale or already-running.
	if existing, ok, err := p.findExistingAlloc(ctx, jobID); err == nil && ok {
		if existing.ClientStatus == api.AllocClientStatusRunning {
			if p.sessionTmuxAlive(ctx, existing) {
				return fmt.Errorf("%w: session %q (alloc: %s)", runtime.ErrSessionExists, name, existing.ID)
			}
			if time.Since(allocCreatedAt(existing)) < startupGracePeriod {
				return fmt.Errorf("%w: session %q (alloc: %s)", runtime.ErrSessionInitializing, name, existing.ID)
			}
		}
		// Stale or terminal — purge and recreate.
		purgeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, _ = p.ops.stopJob(purgeCtx, jobID, true)
		cancel()
	}

	// Step 2: build and register the job.
	job, err := buildJob(name, cfg, p)
	if err != nil {
		return fmt.Errorf("building job for session %q: %w", name, err)
	}
	if _, err := p.ops.registerJob(ctx, job); err != nil {
		return fmt.Errorf("registering job for session %q: %w", name, err)
	}

	// cleanup purges the job on any startup failure after registration.
	cleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = p.ops.stopJob(cleanupCtx, jobID, true)
	}

	ctrlCity := controllerCityPath(cfg.Env)

	// Step 3: wait for an alloc to be placed.
	alloc, err := p.waitForAllocPlaced(ctx, jobID, 120*time.Second)
	if err != nil {
		cleanup()
		return fmt.Errorf("waiting for alloc placement for session %q: %w", name, err)
	}

	// Step 4: stage prestart files (only when needed).
	if !p.prebaked && needsStaging(cfg, ctrlCity) {
		if err := stageFiles(ctx, p.ops, alloc, cfg, ctrlCity, p.stderr); err != nil {
			cleanup()
			return fmt.Errorf("staging files for session %q: %w", name, err)
		}
	}

	// Step 5: wait for the main agent task to be running.
	if err := p.waitForMainTaskRunning(ctx, alloc.ID, 120*time.Second); err != nil {
		cleanup()
		return fmt.Errorf("waiting for agent task in alloc %s: %w", alloc.ID, err)
	}
	// Refresh alloc snapshot — TaskStates and node assignment may have changed.
	if refreshed, _, err := p.ops.getAlloc(ctx, alloc.ID, nil); err == nil {
		alloc = refreshed
	}

	// Step 6: initialize city + beads inside the alloc (only when not prebaked).
	if !p.prebaked {
		if ctrlCity != "" {
			if err := initCityInAlloc(ctx, p.ops, alloc, ctrlCity); err != nil {
				fmt.Fprintf(p.stderr, "gc: warning: initCityInAlloc for %s: %v\n", alloc.ID, err) //nolint:errcheck
			}
		}
		// Signal entrypoint to proceed.
		if _, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
			[]string{"touch", "/workspace/.gc-workspace-ready"}, nil); err != nil {
			fmt.Fprintf(p.stderr, "gc: warning: touch .gc-workspace-ready in %s: %v\n", alloc.ID, err) //nolint:errcheck
		}
	}

	// Step 7: ensure .beads/ state is patched. Warning-only — matches K8s
	// behavior so older prebaked workspaces self-heal instead of failing.
	allocWorkDir := projectedAllocWorkDir(cfg)
	if err := initBeadsInAlloc(ctx, p.ops, alloc, cfg, allocWorkDir, p.managedDoltHost, p.managedDoltPort); err != nil {
		fmt.Fprintf(p.stderr, "gc: warning: initBeadsInAlloc for %s: %v\n", alloc.ID, err) //nolint:errcheck
	}

	// Step 8: wait for tmux session.
	if err := p.waitForTmux(ctx, alloc, 60*time.Second); err != nil {
		cleanup()
		return fmt.Errorf("waiting for tmux in alloc %s: %w", alloc.ID, err)
	}

	// Step 9: enable pane logging for diagnostics.
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "pipe-pane", "-t", tmuxSession, "-o", "cat >> /tmp/agent-output.log"}, nil)

	// Step 10: run session_setup commands.
	for _, cmd := range cfg.SessionSetup {
		if cmd == "" {
			continue
		}
		_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
			[]string{"sh", "-c", cmd}, nil)
	}

	// Step 11: session_setup_script — read script content on the controller,
	// stream it as stdin to /bin/sh inside the alloc.
	if cfg.SessionSetupScript != "" {
		script, err := os.ReadFile(cfg.SessionSetupScript)
		if err != nil {
			fmt.Fprintf(p.stderr, "gc: warning: reading session_setup_script %q for %s: %v\n", cfg.SessionSetupScript, alloc.ID, err) //nolint:errcheck
		} else {
			_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
				[]string{"sh"}, strings.NewReader(string(script)))
		}
	}

	// Step 12: post-start liveness — verify interactive sessions survived
	// startup. Skipped for one-shot lifecycles and sessions without managed
	// startup hints (matches k8sRequiresPostStartLiveness).
	if nomadRequiresPostStartLiveness(cfg) && p.postStartSettle > 0 {
		timer := time.NewTimer(p.postStartSettle)
		select {
		case <-ctx.Done():
			timer.Stop()
			cleanup()
			return fmt.Errorf("waiting for post-start settle for session %q: %w", name, ctx.Err())
		case <-timer.C:
		}
	}
	if nomadRequiresPostStartLiveness(cfg) {
		_, tmuxErr := execCapture(ctx, p.ops, alloc, taskNameAgent,
			[]string{"tmux", "has-session", "-t", tmuxSession}, nil)
		if tmuxErr != nil {
			cleanup()
			return fmt.Errorf("%w: session %q died immediately after startup: %w",
				runtime.ErrSessionDiedDuringStartup, name, tmuxErr)
		}
	}

	// Step 13: send initial nudge if configured.
	if cfg.Nudge != "" {
		_ = p.Nudge(name, runtime.TextContent(cfg.Nudge))
	}

	return nil
}

func nomadRequiresPostStartLiveness(cfg runtime.Config) bool {
	if cfg.Lifecycle == runtime.LifecycleOneShot {
		return false
	}
	return runtime.HasManagedStartupHints(cfg)
}

// Stop deregisters the session's job (with purge), removing all allocs.
// Idempotent: returns nil if the job is already absent.
func (p *Provider) Stop(name string) error {
	ctx := context.Background()
	jobID := SanitizeJobID(name)
	if _, err := p.ops.stopJob(ctx, jobID, true); err != nil {
		if errors.Is(err, ErrNomadNotFound) {
			return nil
		}
		// Best-effort: matches K8s semantics where listPods failures are swallowed.
		return nil
	}
	return nil
}

// Interrupt sends Ctrl-C to the tmux session inside the alloc.
func (p *Provider) Interrupt(name string) error {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "send-keys", "-t", tmuxSession, "C-c"}, nil)
	return nil
}

// IsRunning reports whether the session has a running alloc with a live tmux
// session. Two-step check mirrors K8s: alloc must be ClientStatus=running
// AND `tmux has-session` must succeed inside the agent task.
func (p *Provider) IsRunning(name string) bool {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return false
	}
	return p.sessionTmuxAlive(ctx, alloc)
}

// IsAttached reports whether a user terminal is currently connected to the
// tmux session inside the alloc.
func (p *Provider) IsAttached(name string) bool {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return false
	}
	output, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "display-message", "-t", tmuxSession, "-p", "#{session_attached}"}, nil)
	if err != nil {
		return false
	}
	return strings.TrimSpace(output) == "1"
}

// Attach shells out to `nomad alloc exec -it` for full TTY passthrough.
// Mirror of k8s.Attach (which shells to kubectl exec) — the api client's
// Exec method also works but the CLI handles terminal raw-mode + resize
// signals out of the box, which is what users expect from a shell-attach.
func (p *Provider) Attach(name string) error {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return fmt.Errorf("attach: no running alloc for session %q", name)
	}

	args := []string{}
	if p.namespace != "" {
		args = append(args, "-namespace", p.namespace)
	}
	args = append(args, "alloc", "exec", "-i", "-t", "-task", taskNameAgent,
		alloc.ID, "tmux", "attach", "-t", tmuxSession)

	cmd := exec.CommandContext(ctx, "nomad", args...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// ProcessAlive checks if the named processes are running inside the alloc.
// Returns true if processNames is empty (no check possible), matching the
// Provider interface contract.
func (p *Provider) ProcessAlive(name string, processNames []string) bool {
	if len(processNames) == 0 {
		return true
	}
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return false
	}
	// Reject allocs that are draining or already terminal.
	if isTerminalAlloc(alloc) || alloc.DesiredStatus == api.AllocDesiredStatusStop {
		return false
	}
	for _, pname := range processNames {
		if _, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
			[]string{"pgrep", "-f", pname}, nil); err == nil {
			return true
		}
	}
	return false
}

// Nudge types a message into the tmux session followed by Enter. Uses -l so
// tmux key names in the message text are not interpreted as keystrokes.
func (p *Provider) Nudge(name string, content []runtime.ContentBlock) error {
	message := runtime.FlattenText(content)
	if message == "" {
		return nil
	}
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "send-keys", "-t", tmuxSession, "-l", message}, nil)
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "send-keys", "-t", tmuxSession, "Enter"}, nil)
	return nil
}

// SendKeys sends bare keystrokes to the tmux session (no trailing Enter).
func (p *Provider) SendKeys(name string, keys ...string) error {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	args := []string{"tmux", "send-keys", "-t", tmuxSession}
	args = append(args, keys...)
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent, args, nil)
	return nil
}

// RunLive re-applies session_live commands. Not yet supported for Nomad
// (mirrors the K8s placeholder).
func (p *Provider) RunLive(_ string, _ runtime.Config) error {
	return nil
}

// SetMeta stores a key-value pair in the tmux environment.
func (p *Provider) SetMeta(name, key, value string) error {
	ctx := context.Background()
	alloc, err := p.findAnyAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "set-environment", "-t", tmuxSession, key, value}, nil)
	return nil
}

// GetMeta retrieves a metadata value from the tmux environment.
// tmux output: "KEY=VALUE" (set) or "-KEY" (explicitly unset).
func (p *Provider) GetMeta(name, key string) (string, error) {
	ctx := context.Background()
	alloc, err := p.findAnyAlloc(ctx, name)
	if err != nil {
		return "", nil
	}
	output, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "show-environment", "-t", tmuxSession, key}, nil)
	if err != nil {
		return "", nil
	}
	output = strings.TrimSpace(output)
	if strings.HasPrefix(output, "-") {
		return "", nil
	}
	if _, val, ok := strings.Cut(output, "="); ok {
		return val, nil
	}
	return "", nil
}

// RemoveMeta removes a metadata key from the tmux environment.
func (p *Provider) RemoveMeta(name, key string) error {
	ctx := context.Background()
	alloc, err := p.findAnyAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "set-environment", "-t", tmuxSession, "-u", key}, nil)
	return nil
}

// Peek captures the last N lines of tmux pane output. lines <= 0 captures
// all available scrollback.
func (p *Provider) Peek(name string, lines int) (string, error) {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return "", nil
	}
	var cmd []string
	if lines > 0 {
		cmd = []string{"tmux", "capture-pane", "-t", tmuxSession, "-p", "-S", "-" + strconv.Itoa(lines)}
	} else {
		cmd = []string{"tmux", "capture-pane", "-t", tmuxSession, "-p", "-S", "-"}
	}
	output, err := execCapture(ctx, p.ops, alloc, taskNameAgent, cmd, nil)
	if err != nil {
		return "", nil
	}
	return output, nil
}

// ListRunning returns names of all running sessions with the given prefix.
// Iterates jobs in the provider's namespace, filters by gc-session Meta
// marker, and keeps those whose Job.Name starts with prefix and have at
// least one running alloc in the agent task group.
func (p *Provider) ListRunning(prefix string) ([]string, error) {
	ctx := context.Background()
	jobs, _, err := p.ops.listJobs(ctx, nil)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, j := range jobs {
		if j == nil {
			continue
		}
		// Discriminate gc-owned jobs via the Meta marker buildJob sets.
		// Falls back to Name-only filter when Meta isn't populated (older
		// clusters, or if the list query didn't request Meta).
		if len(j.Meta) > 0 {
			if _, ok := j.Meta["gc_session"]; !ok {
				if _, ok := j.Meta["gc-session-name"]; !ok {
					continue
				}
			}
		}
		// Resolve raw session name: prefer Meta["gc-session-name"]
		// (the verbatim controller-side label), then Job.Name.
		name := j.Meta["gc-session-name"]
		if name == "" {
			name = j.Name
		}
		if name == "" {
			continue
		}
		if prefix != "" && !strings.HasPrefix(name, prefix) {
			continue
		}
		if !jobHasRunningAgentAlloc(j) {
			continue
		}
		names = append(names, name)
	}
	return names, nil
}

// GetLastActivity returns the time of the last I/O in the tmux session.
// Reads tmux's session_activity (Unix seconds) via display-message.
func (p *Provider) GetLastActivity(name string) (time.Time, error) {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return time.Time{}, nil
	}
	output, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "display-message", "-t", tmuxSession, "-p", "#{session_activity}"}, nil)
	if err != nil {
		return time.Time{}, nil
	}
	epoch := strings.TrimSpace(output)
	if epoch == "" {
		return time.Time{}, nil
	}
	secs, err := strconv.ParseInt(epoch, 10, 64)
	if err != nil {
		return time.Time{}, nil
	}
	return time.Unix(secs, 0), nil
}

// ClearScrollback clears the tmux scrollback buffer.
func (p *Provider) ClearScrollback(name string) error {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	_, _ = execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "clear-history", "-t", tmuxSession}, nil)
	return nil
}

// CopyTo copies src (local file/dir) into the alloc at relDst under
// /workspace. Best-effort: returns nil if the session is unknown.
func (p *Provider) CopyTo(name, src, relDst string) error {
	ctx := context.Background()
	alloc, err := p.findRunningAlloc(ctx, name)
	if err != nil {
		return nil // best-effort
	}
	dst := allocWorkspacePath
	if relDst != "" {
		dst = allocWorkspacePath + "/" + relDst
	}
	return copyPathToAllocTask(ctx, p.ops, alloc, taskNameAgent, src, dst)
}

// Capabilities reports what this provider can reliably detect. Matches
// K8s: activity is available via tmux session_activity, attachment cannot
// be inferred from the controller host without exec-ing tmux.
func (p *Provider) Capabilities() runtime.ProviderCapabilities {
	return runtime.ProviderCapabilities{
		CanReportActivity: true,
	}
}

// SleepCapability reports that Nomad sessions participate in timed-only
// idle sleep — same constraint as K8s, since the controller can't observe
// attachment state from outside the alloc.
func (p *Provider) SleepCapability(string) runtime.SessionSleepCapability {
	return runtime.SessionSleepCapabilityTimedOnly
}

// --- Internal helpers ---

// findRunningAlloc returns the running alloc for the named session. Used by
// every read-side method; treats absence as an error so callers can no-op.
//
// Two-stage filter: server-side by JobID (cheap, single bexpr clause), then
// client-side by ClientStatus so the fake's simple filter parser works the
// same way as the real Nomad backend.
func (p *Provider) findRunningAlloc(ctx context.Context, name string) (*api.Allocation, error) {
	jobID := SanitizeJobID(name)
	stubs, _, err := p.ops.listAllocs(ctx, allocFilterByJobID(jobID), nil)
	if err != nil {
		return nil, err
	}
	for _, s := range stubs {
		if s == nil || s.ClientStatus != api.AllocClientStatusRunning {
			continue
		}
		alloc, _, err := p.ops.getAlloc(ctx, s.ID, nil)
		if err != nil {
			continue
		}
		return alloc, nil
	}
	return nil, fmt.Errorf("no running alloc for session %q", name)
}

// findAnyAlloc returns the most recent alloc for the session regardless of
// status. Used by SetMeta/GetMeta/RemoveMeta where best-effort tmux writes
// against a draining or transitioning alloc are still useful.
func (p *Provider) findAnyAlloc(ctx context.Context, name string) (*api.Allocation, error) {
	jobID := SanitizeJobID(name)
	filter := fmt.Sprintf(`JobID == %q`, jobID)
	stubs, _, err := p.ops.listAllocs(ctx, filter, nil)
	if err != nil {
		return nil, err
	}
	for _, s := range stubs {
		if s == nil {
			continue
		}
		alloc, _, err := p.ops.getAlloc(ctx, s.ID, nil)
		if err != nil {
			continue
		}
		return alloc, nil
	}
	return nil, fmt.Errorf("no alloc for session %q", name)
}

// findExistingAlloc returns the first alloc found for the job ID along with
// a present flag. Used by Start's preflight to decide between
// ErrSessionExists / ErrSessionInitializing / purge-and-recreate.
func (p *Provider) findExistingAlloc(ctx context.Context, jobID string) (*api.Allocation, bool, error) {
	filter := fmt.Sprintf(`JobID == %q`, jobID)
	stubs, _, err := p.ops.listAllocs(ctx, filter, nil)
	if err != nil {
		return nil, false, err
	}
	if len(stubs) == 0 {
		return nil, false, nil
	}
	for _, s := range stubs {
		if s == nil {
			continue
		}
		alloc, _, err := p.ops.getAlloc(ctx, s.ID, nil)
		if err != nil {
			continue
		}
		return alloc, true, nil
	}
	return nil, false, nil
}

// sessionTmuxAlive reports whether `tmux has-session` succeeds inside the
// agent task. Used by Start (to disambiguate stale vs initializing) and by
// IsRunning.
func (p *Provider) sessionTmuxAlive(ctx context.Context, alloc *api.Allocation) bool {
	if alloc == nil {
		return false
	}
	_, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
		[]string{"tmux", "has-session", "-t", tmuxSession}, nil)
	return err == nil
}

// waitForAllocPlaced polls listAllocs until one alloc appears for jobID, then
// returns the full Allocation. Mirror of k8s.waitForPodRunning's early phase
// (the wait-for-running part happens in waitForMainTaskRunning).
func (p *Provider) waitForAllocPlaced(ctx context.Context, jobID string, timeout time.Duration) (*api.Allocation, error) {
	deadline := time.Now().Add(timeout)
	filter := fmt.Sprintf(`JobID == %q`, jobID)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		stubs, _, err := p.ops.listAllocs(ctx, filter, nil)
		if err == nil {
			for _, s := range stubs {
				if s == nil {
					continue
				}
				alloc, _, err := p.ops.getAlloc(ctx, s.ID, nil)
				if err == nil && alloc != nil {
					return alloc, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, fmt.Errorf("no alloc placed for job %s after %s", jobID, timeout)
}

// waitForMainTaskRunning polls until the alloc's "agent" task is in the
// "running" state. Tasks transition: pending → running → dead (or failed).
func (p *Provider) waitForMainTaskRunning(ctx context.Context, allocID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		alloc, _, err := p.ops.getAlloc(ctx, allocID, nil)
		if err == nil && alloc != nil {
			if isTerminalAlloc(alloc) {
				return fmt.Errorf("alloc %s reached terminal state %s before task started", allocID, alloc.ClientStatus)
			}
			if state, ok := alloc.TaskStates[taskNameAgent]; ok {
				if state.State == "running" {
					return nil
				}
				if state.State == "dead" && state.Failed {
					return fmt.Errorf("agent task in alloc %s failed", allocID)
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("agent task not running in alloc %s after %s", allocID, timeout)
}

// waitForTmux polls `tmux has-session` until it succeeds (or timeout). Tmux
// can take a few seconds to start after the main task is running, especially
// when the entrypoint does prestart credential staging.
func (p *Provider) waitForTmux(ctx context.Context, alloc *api.Allocation, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if _, err := execCapture(ctx, p.ops, alloc, taskNameAgent,
			[]string{"tmux", "has-session", "-t", tmuxSession}, nil); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("tmux session not ready in alloc %s after %s", alloc.ID, timeout)
}

// allocCreatedAt returns the alloc's create time. Nomad records CreateTime
// in nanoseconds since Unix epoch on the Allocation; ModifyTime is the
// last state-transition time. We use CreateTime so the startup-grace check
// measures elapsed wall-clock since scheduling.
func allocCreatedAt(alloc *api.Allocation) time.Time {
	if alloc == nil || alloc.CreateTime == 0 {
		return time.Time{}
	}
	return time.Unix(0, alloc.CreateTime)
}

// jobHasRunningAgentAlloc inspects the job summary stub for at least one
// running alloc in the agent task group. Avoids per-job alloc lookups for
// the common ListRunning scan.
func jobHasRunningAgentAlloc(j *api.JobListStub) bool {
	if j == nil || j.JobSummary == nil {
		return false
	}
	if tg, ok := j.JobSummary.Summary[taskGroupName]; ok && tg.Running > 0 {
		return true
	}
	return false
}

// allocCitySkip reports paths under the controller city directory that must
// not be streamed into the alloc when seeding /tmp/city-src for
// `gc init --from`. Returning true omits the entry (and, for a directory, its
// whole subtree) from the archive.
//
// A migrated agent reaches beads through the managed Dolt service (projected
// GC_DOLT_* env; dolt_mode=server) and keeps its own runtime state, so the
// controller's runtime data (.gc), local Dolt working copies and backups
// (.beads/dolt, .beads/backup), and the append-only interaction log
// (.beads/interactions.jsonl) are never read inside the alloc — they are pure
// transfer cost. For a production city those trees are multiple gigabytes;
// tarring and streaming them over the exec channel overruns the supervisor's
// start deadline before initCityInAlloc can write .gc-workspace-ready, so tmux
// never starts (le-pils.18). The small canonical .beads files (metadata.json,
// config.yaml, …) are kept so initBeadsInAlloc patches the existing connection
// target instead of bootstrapping fresh.
//
// This is a superset of cmd/gc initFromSkip (which only drops .gc and
// _test.go): the alloc source is the full production city, not a lightweight
// template, so the heavy Dolt data must be excluded too.
func allocCitySkip(rel string, _ bool) bool {
	rel = filepath.ToSlash(rel)
	switch rel {
	case ".gc", ".beads/dolt", ".beads/backup", ".beads/interactions.jsonl":
		return true
	}
	for _, dir := range []string{".gc/", ".beads/dolt/", ".beads/backup/"} {
		if strings.HasPrefix(rel, dir) {
			return true
		}
	}
	return false
}

// initCityInAlloc copies the controller city directory into the alloc and
// runs `gc init --from` inside the alloc. Mirror of k8s.initCityInPod.
//
// The copy excludes the heavy, alloc-irrelevant trees (see allocCitySkip):
// without that filter a multi-gigabyte production city cannot be staged within
// the supervisor's start deadline (le-pils.18).
func initCityInAlloc(ctx context.Context, ops nomadOps, alloc *api.Allocation, ctrlCity string) error {
	if err := copyDirToAllocTaskFiltered(ctx, ops, alloc, taskNameAgent, ctrlCity, "/tmp/city-src", allocCitySkip); err != nil {
		return err
	}
	// GC_DOLT=skip prevents gc init from starting a local Dolt server; the
	// alloc consumes the projected GC_DOLT_* env (which points at the
	// in-cluster managed alias) instead. --skip-provider-readiness avoids
	// re-running the host-side provider auth probe inside the alloc: the
	// supervisor already validated readiness before scheduling, and the
	// projected credentials (e.g. /secrets/claude/.credentials.json) do not
	// sit at the paths the per-provider probes inspect (le-pils.23).
	// GC_INIT_SKIP_SUPERVISOR=1 short-circuits the supervisor-registration
	// step at the end of gc init: containers have no per-user systemd
	// instance, so `gc supervisor install` (invoked transitively by
	// registerCityWithSupervisor) cannot succeed, and the alloc is itself
	// managed by the host-side supervisor that scheduled it (le-pils.25).
	if _, err := execCapture(ctx, ops, alloc, taskNameAgent,
		[]string{"env", "GC_DOLT=skip", "GC_INIT_SKIP_SUPERVISOR=1", "gc", "init", "--skip-provider-readiness", "--from", "/tmp/city-src", "/workspace"}, nil); err != nil {
		return err
	}
	_, _ = execCapture(ctx, ops, alloc, taskNameAgent,
		[]string{"rm", "-rf", "/tmp/city-src"}, nil)
	return nil
}

// initBeadsInAlloc ensures the alloc workspace has usable .beads state. It
// preserves the K8s warning-only self-heal behavior: patch existing
// metadata or bootstrap fresh, leaning on python3 + bd inside the alloc.
func initBeadsInAlloc(ctx context.Context, ops nomadOps, alloc *api.Allocation, cfg runtime.Config, allocWorkDir, managedHost, managedPort string) error {
	projected, err := projectedAllocDoltEnv(cfg.Env, managedHost, managedPort)
	if err != nil {
		return err
	}
	if len(projected) == 0 {
		return nil
	}
	doltHost := projected["GC_DOLT_HOST"]
	doltPort := projected["GC_DOLT_PORT"]
	storeRoot := projectedAllocStoreRoot(cfg, allocWorkDir)
	prefix := strings.TrimSpace(cfg.Env["GC_BEADS_PREFIX"])
	if prefix == "" {
		return fmt.Errorf("missing projected GC_BEADS_PREFIX")
	}

	portNum, err := strconv.Atoi(doltPort)
	if err != nil {
		return fmt.Errorf("invalid projected GC_DOLT_PORT %q: %w", doltPort, err)
	}
	patchJSON, err := json.Marshal(map[string]any{
		"dolt_server_host": doltHost,
		"dolt_server_port": portNum,
	})
	if err != nil {
		return fmt.Errorf("marshaling beads patch: %w", err)
	}
	patchB64 := base64.StdEncoding.EncodeToString(patchJSON)
	prefixB64 := base64.StdEncoding.EncodeToString([]byte(prefix))
	storeRootB64 := base64.StdEncoding.EncodeToString([]byte(storeRoot))

	patchCmd := fmt.Sprintf(
		`WD=$(echo '%s' | base64 -d) && cd "$WD" && PATCH=$(echo '%s' | base64 -d) && `+
			`if [ -f .beads/metadata.json ]; then `+
			`python3 -c "import json,sys; `+
			`m=json.load(open('.beads/metadata.json')); `+
			`p=json.loads(sys.argv[1]); m.update(p); m.pop('project_id', None); `+
			`json.dump(m,open('.beads/metadata.json','w'),indent=2)" "$PATCH" 2>/dev/null || `+
			`python3 -c "import json,sys; `+
			`m=json.load(open('.beads/metadata.json')); `+
			`p=json.loads(sys.stdin.read()); m.update(p); m.pop('project_id', None); `+
			`json.dump(m,open('.beads/metadata.json','w'),indent=2)" <<< "$PATCH"; `+
			`else PREFIX=$(echo '%s' | base64 -d) && `+
			`DOLT_HOST=$(echo '%s' | base64 -d) && `+
			`DOLT_PORT=$(echo '%s' | base64 -d) && `+
			`yes | BEADS_DIR="$WD/.beads" bd init --server --server-host "$DOLT_HOST" --server-port "$DOLT_PORT" -p "$PREFIX" --skip-hooks --skip-agents; fi`,
		storeRootB64, patchB64, prefixB64,
		base64.StdEncoding.EncodeToString([]byte(doltHost)),
		base64.StdEncoding.EncodeToString([]byte(doltPort)),
	)
	// Exec via bash, not sh: the patchCmd uses a bash-only here-string
	// (`<<< "$PATCH"`) as a fallback when passing the patch as argv[1]
	// fails. /bin/sh in the alloc image is dash, which rejects the script
	// at parse time with "Syntax error: redirection unexpected" even
	// though the bash-only branch is never executed. bash is part of the
	// gc-agent image (le-pils.25).
	_, err = execCapture(ctx, ops, alloc, taskNameAgent, []string{"bash", "-c", patchCmd}, nil)
	return err
}

// projectedAllocStoreRoot mirrors projectedPodStoreRoot: pick GC_STORE_ROOT
// (or fall back through WorkDir → city root), then remap controller paths
// to alloc-side /workspace.
func projectedAllocStoreRoot(cfg runtime.Config, allocWorkDir string) string {
	storeRoot := strings.TrimSpace(cfg.Env["GC_STORE_ROOT"])
	if storeRoot == "" {
		storeRoot = strings.TrimSpace(cfg.WorkDir)
	}
	if storeRoot == "" {
		storeRoot = controllerCityPath(cfg.Env)
	}
	storeRoot = remapControllerPathToAlloc(storeRoot, controllerCityPath(cfg.Env))
	if storeRoot == "" {
		return allocWorkDir
	}
	return storeRoot
}

// copyPathToAllocTask is the post-Start copy used by Provider.CopyTo. Unlike
// stageFiles (which routes to taskNameStage), this targets a specific task
// — typically taskNameAgent — so callers can drop files into the running
// session's workspace.
func copyPathToAllocTask(ctx context.Context, ops nomadOps, alloc *api.Allocation, task, src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return nil // best-effort: skip missing source silently
	}
	if info.IsDir() {
		return copyDirToAllocTask(ctx, ops, alloc, task, src, dst)
	}

	parentDir := filepath.Dir(dst)
	_, _ = execCapture(ctx, ops, alloc, task,
		[]string{"mkdir", "-p", parentDir}, nil)

	var buf bytes.Buffer
	if err := tarFile(src, info, filepath.Base(dst), &buf); err != nil {
		return fmt.Errorf("creating tar of %s: %w", src, err)
	}
	_, err = execCapture(ctx, ops, alloc, task,
		[]string{"tar", "xf", "-", "-C", parentDir}, &buf)
	return err
}

// copyDirToAllocTask tars a directory and pipes it through tar xf inside the
// alloc against an arbitrary task. Same pattern as staging.go's
// copyDirToAlloc but parameterized on task name so post-Start copies can
// target the agent task.
func copyDirToAllocTask(ctx context.Context, ops nomadOps, alloc *api.Allocation, task, srcDir, dstDir string) error {
	return copyDirToAllocTaskFiltered(ctx, ops, alloc, task, srcDir, dstDir, nil)
}

// copyDirToAllocTaskFiltered is copyDirToAllocTask with an optional skip
// predicate forwarded to tarDirFiltered, so callers can omit subtrees from the
// streamed archive instead of paying to transfer (and then discard) them. A
// nil skip copies the whole directory.
func copyDirToAllocTaskFiltered(ctx context.Context, ops nomadOps, alloc *api.Allocation, task, srcDir, dstDir string, skip func(rel string, isDir bool) bool) error {
	info, err := os.Stat(srcDir)
	if err != nil || !info.IsDir() {
		return nil
	}
	_, _ = execCapture(ctx, ops, alloc, task,
		[]string{"mkdir", "-p", dstDir}, nil)

	var buf bytes.Buffer
	if err := tarDirFiltered(srcDir, &buf, skip); err != nil {
		return fmt.Errorf("creating tar of %s: %w", srcDir, err)
	}
	// Restrict to non-empty extraction destination — tar -C "" silently
	// extracts to PWD, which is the staging task's CWD (not /workspace).
	if strings.TrimSpace(dstDir) == "" {
		return fmt.Errorf("copyDirToAllocTask: empty dstDir")
	}
	_, err = execCapture(ctx, ops, alloc, task,
		[]string{"tar", "xf", "-", "-C", dstDir}, &buf)
	return err
}

// allocFilterByJobID is a small helper for tests that want to construct the
// same bexpr filter the provider uses.
func allocFilterByJobID(jobID string) string {
	return fmt.Sprintf(`JobID == %q`, jobID)
}

// Compile-time interface checks for the optional capability extensions.
var (
	_ runtime.SleepCapabilityProvider = (*Provider)(nil)
)
