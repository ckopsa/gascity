// Job spec builder for the nomad package. Equivalent to internal/runtime/k8s/pod.go:
// it translates a runtime.Config into a Nomad api.Job for a single agent
// allocation. The shape mirrors the K8s pod manifest so the same controller
// logic (staging, peek, exec) can drive either provider with minimal
// per-provider conditionals.
//
// Mapping at a glance:
//
//	K8s pod                       Nomad allocation
//	------------------------------------------------------
//	pod (single container)        Job → TaskGroup → Task "agent"
//	init container                Task "stage" with prestart lifecycle hook
//	EmptyDir volume               Alloc dir shared between tasks via
//	                              docker `volumes = ["alloc/workspace:/workspace"]`
//	Secret env mount              Template block with nomadVar source
//	Labels + Annotations          Job/TaskGroup/Task Meta
//	resources.requests/limits     Resources.CPU (MHz) / MemoryMB

package nomad

import (
	"encoding/base64"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"

	"github.com/gastownhall/gascity/internal/citylayout"
	"github.com/gastownhall/gascity/internal/pathutil"
	"github.com/gastownhall/gascity/internal/runtime"
)

const (
	// allocManagedDoltHost is the default in-cluster Dolt service alias for
	// allocs.  Mirrors podManagedDoltHost in the K8s provider; allocs reach
	// Dolt through a Nomad/Consul service rather than a K8s service.
	allocManagedDoltHost = "dolt.service.consul"
	allocManagedDoltPort = "3307"

	// taskNameAgent is the main task name in every job spec.
	taskNameAgent = "agent"
	// taskNameStage is the prestart staging task name when staging is needed.
	taskNameStage = "stage"

	// taskGroupName is the single task group every agent job uses. A
	// constant keeps cross-task references (filters, exec target) stable.
	taskGroupName = "agent"

	// allocWorkspacePath is the in-alloc mount path for the workspace
	// volume; both the main task and prestart task see /workspace pointing
	// at ${NOMAD_ALLOC_DIR}/workspace.
	allocWorkspacePath = "/workspace"

	// allocSharedSourcePath is the alloc-relative bind source the docker
	// driver mounts at /workspace. The "alloc/" prefix is interpreted by
	// the docker driver as a path under ${NOMAD_ALLOC_DIR}, so tasks in the
	// same group share state through it without enabling
	// docker.volumes.enabled on the client.
	allocSharedSourcePath = "alloc/workspace"
)

// buildJob creates a Nomad job spec for an agent allocation.
//
// Compatibility note: the entrypoint shell script, env projection, and
// per-LINUX_USERNAME user creation are identical to k8s/pod.go's buildPod so
// the same agent image works under either provider. Path remapping converts
// controller-side paths (e.g. /city/...) into alloc-side /workspace/... at
// the env-projection edge.
func buildJob(name string, cfg runtime.Config, p *Provider) (*api.Job, error) {
	if p.image == "" {
		return nil, fmt.Errorf("nomad: image is required to build job for %q", name)
	}

	jobID := SanitizeJobID(name)
	sessionLabel := SanitizeMetaValue(name)
	agentName := cfg.Env["GC_ALIAS"]
	if agentName == "" {
		agentName = cfg.Env["GC_AGENT"]
	}
	if agentName == "" {
		agentName = "unknown"
	}
	agentLabel := SanitizeMetaValue(agentName)

	allocWorkDir := projectedAllocWorkDir(cfg)
	ctrlCity := controllerCityPath(cfg.Env)

	tmuxCmd := buildAgentEntrypoint(cfg, allocWorkDir, ctrlCity, p.prebaked, p.claudePassCliVault, p.claudePassCliItem)

	env, err := buildAllocEnv(cfg.Env, allocWorkDir, p.managedDoltHost, p.managedDoltPort, p.doltServiceName)
	if err != nil {
		return nil, err
	}
	if p.claudePassCliPATVar != "" {
		env["PROTON_PASS_KEY_PROVIDER"] = "fs"
		env["PROTON_PASS_SESSION_DIR"] = "/tmp/pass-agent-" + SanitizeJobID(name)
	}

	mainTask := &api.Task{
		Name:   taskNameAgent,
		Driver: "docker",
		Config: map[string]interface{}{
			"image":      p.image,
			"force_pull": true,
			"command":    "/bin/sh",
			"args":       []string{"-c", tmuxCmd},
			"work_dir":   allocWorkDir,
			"volumes":    []string{fmt.Sprintf("%s:%s", allocSharedSourcePath, allocWorkspacePath)},
			// Allocate a TTY so tmux's interactive control surfaces work.
			"tty":         true,
			"interactive": true,
		},
		Env:       env,
		Resources: buildResources(p),
		Meta: map[string]string{
			"gc_session": sessionLabel,
			"gc_agent":   agentLabel,
		},
		KillTimeout: durationPtr(p.killTimeout),
		KillSignal:  "SIGINT",
	}
	if len(p.secretTemplates) > 0 {
		mainTask.Templates = append(mainTask.Templates, p.secretTemplates...)
	}
	if p.doltServiceName != "" {
		mainTask.Templates = append(mainTask.Templates, doltServiceTemplate(p.doltServiceName))
	}

	tg := &api.TaskGroup{
		Name:  stringPtr(taskGroupName),
		Count: intPtr(1),
		Tasks: []*api.Task{mainTask},
		Meta: map[string]string{
			"gc_session": sessionLabel,
			"gc_agent":   agentLabel,
		},
		// EphemeralDisk backs the alloc-shared /workspace volume. Sticky and
		// Migrate are off — allocs are single-use, and the controller
		// re-stages on every Start.
		EphemeralDisk: &api.EphemeralDisk{
			Sticky:  boolPtr(false),
			Migrate: boolPtr(false),
			SizeMB:  intPtr(maxInt(p.diskMB, 300)),
		},
	}

	// Prestart staging task: serves the same role as the K8s init
	// container — block main task startup until external staging
	// (le-nno1.5) writes /workspace/.gc-ready. Skipped for prebaked images
	// and when no staging is required.
	if !p.prebaked && needsStaging(cfg, ctrlCity) {
		tg.Tasks = append(tg.Tasks, &api.Task{
			Name:   taskNameStage,
			Driver: "docker",
			Lifecycle: &api.TaskLifecycle{
				Hook:    "prestart",
				Sidecar: false,
			},
			Config: map[string]interface{}{
				"image":   p.image,
				"command": "/bin/sh",
				"args": []string{
					"-c",
					"while [ ! -f " + allocWorkspacePath + "/.gc-ready ]; do sleep 0.5; done",
				},
				"volumes": []string{fmt.Sprintf("%s:%s", allocSharedSourcePath, allocWorkspacePath)},
			},
			Resources: &api.Resources{
				CPU:      intPtr(100),
				MemoryMB: intPtr(64),
			},
		})
	}

	// Optional service registration via Nomad's native provider. Used by
	// the dashboard for discovery without needing to scan every alloc.
	if p.serviceName != "" {
		tg.Services = []*api.Service{{
			Name:        p.serviceName,
			Tags:        append([]string{"gc-agent"}, p.serviceTags...),
			Provider:    "nomad",
			TaskName:    taskNameAgent,
			AddressMode: "alloc",
		}}
	}

	job := api.NewServiceJob(jobID, name, p.region, p.jobPriority)
	if p.namespace != "" {
		job.Namespace = stringPtr(p.namespace)
	}
	if p.nodePool != "" {
		job.NodePool = stringPtr(p.nodePool)
	}
	if len(p.datacenters) > 0 {
		job.Datacenters = append([]string(nil), p.datacenters...)
	} else {
		job.Datacenters = []string{"*"}
	}
	job.Meta = map[string]string{
		"gc_session":      sessionLabel,
		"gc_agent":        agentLabel,
		"gc-session-name": name,
	}
	job.AddTaskGroup(tg)

	return job, nil
}

// buildAgentEntrypoint constructs the shell command the main task runs. It is
// a verbatim port of the tmuxCmd assembly in k8s/pod.go.buildPod: the same
// base64-encoded prestart commands, dynamic user creation when LINUX_USERNAME
// is set, credential copy from /tmp/claude-secret (Nomad templates can render
// to /secrets/...), and tmux new-session under either gcagent or the dynamic
// user.
//
// passCliVault and passCliItem name the Proton Pass vault and item the
// entrypoint should ask `pass-cli item view` for when the
// PROTON_PASS_PERSONAL_ACCESS_TOKEN env var is present at runtime (pass-cli
// mode, configured upstream by GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR). When the
// PAT env var is absent the entrypoint falls back to the direct
// /secrets/claude/ copy used pre-pass-cli, so jobs without pass-cli wiring
// keep their previous credential-projection behavior.
func buildAgentEntrypoint(cfg runtime.Config, allocWorkDir, ctrlCity string, prebaked bool, passCliVault, passCliItem string) string {
	agentCmd := cfg.Command
	if agentCmd == "" {
		agentCmd = "/bin/bash"
	}
	if ctrlCity != "" {
		agentCmd = strings.ReplaceAll(agentCmd, ctrlCity, allocWorkspacePath)
	}
	cmdB64 := base64.StdEncoding.EncodeToString([]byte(agentCmd))

	var preStartCmds string
	for _, cmd := range cfg.PreStart {
		c := cmd
		if ctrlCity != "" {
			c = strings.ReplaceAll(c, ctrlCity, allocWorkspacePath)
		}
		b64 := base64.StdEncoding.EncodeToString([]byte(c))
		preStartCmds += fmt.Sprintf("echo '%s' | base64 -d | sh; ", b64)
	}

	linuxUsername := cfg.Env["LINUX_USERNAME"]
	var userSetup string
	if linuxUsername != "" {
		userSetup = fmt.Sprintf(
			`id "%s" >/dev/null 2>&1 || useradd -m -s /bin/bash "%s"; `+
				`echo "%s ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/"%s" && chmod 0440 /etc/sudoers.d/"%s"; `+
				`mkdir -p "%s" && chown -R "%s" "%s"; `+
				`export HOME="/home/%s"; `,
			linuxUsername, linuxUsername,
			linuxUsername, linuxUsername, linuxUsername,
			allocWorkDir, linuxUsername, allocWorkDir,
			linuxUsername,
		)
	}

	credCopy := buildCredCopy(passCliVault, passCliItem)
	wsWait := ""
	if !prebaked {
		wsWait = `while [ ! -f ` + allocWorkspacePath + `/.gc-workspace-ready ]; do sleep 0.5; done; `
	}

	var tmuxCmd string
	if linuxUsername != "" {
		tmuxCmd = fmt.Sprintf(
			"%s%s%s%sCMD=$(echo '%s' | base64 -d) && "+
				`su - %s -c "cd %s && tmux new-session -d -s %s \"$CMD\" && sleep infinity"`,
			userSetup, credCopy, wsWait, preStartCmds, cmdB64,
			linuxUsername, allocWorkDir, tmuxSession,
		)
	} else {
		tmuxCmd = fmt.Sprintf(
			"%s%s%sCMD=$(echo '%s' | base64 -d) && tmux new-session -d -s %s \"$CMD\" && sleep infinity",
			credCopy, wsWait, preStartCmds, cmdB64, tmuxSession,
		)
	}

	return tmuxCmd
}

// buildCredCopy returns the shell snippet that loads claude credentials into
// $HOME/.claude/ before tmux starts. Two runtime branches:
//
//   - PROTON_PASS_PERSONAL_ACCESS_TOKEN set: pass-cli mode. The agent logs in
//     to Proton Pass with the rendered PAT, then reads the `credentials` field
//     from <vault>/<item> straight into $HOME/.claude/.credentials.json. The
//     login/view steps are idempotent; failures are swallowed so a missing PAT
//     surfaces inside tmux (as a claude auth failure) rather than blocking the
//     alloc.
//   - PROTON_PASS_PERSONAL_ACCESS_TOKEN absent: legacy /secrets/claude/ copy.
//     The PAT template's `with nomadVar` guard renders the env line empty when
//     the variable isn't seeded, so this also handles "pass-cli configured but
//     PAT missing" by falling back to direct-mount semantics.
//
// Always ends with the git safe.directory guard so workspace ownership quirks
// don't break committee-driven workflows downstream. Trailing "; " preserves
// the verbatim format expected by the surrounding fmt.Sprintf templates.
func buildCredCopy(passCliVault, passCliItem string) string {
	passCliBranch := fmt.Sprintf(
		`mkdir -p "$HOME/.claude"; `+
			`pass-cli login >/dev/null 2>&1 || true; `+
			`PROTON_PASS_AGENT_REASON='Agent startup: load Claude credentials' `+
			`pass-cli item view --vault-name '%s' --item-title '%s' --field credentials `+
			`> "$HOME/.claude/.credentials.json" 2>/dev/null || true; `+
			`chmod 700 "$HOME/.claude" 2>/dev/null; `+
			`chmod 600 "$HOME/.claude/.credentials.json" 2>/dev/null; `,
		passCliVault, passCliItem,
	)
	directBranch := `mkdir -p $HOME/.claude && cp -rL /secrets/claude/. $HOME/.claude/ 2>/dev/null; `

	return `if [ -n "$PROTON_PASS_PERSONAL_ACCESS_TOKEN" ]; then ` +
		passCliBranch +
		`else ` + directBranch +
		`fi; git config --global --add safe.directory '*' 2>/dev/null; `
}

// buildAllocEnv creates the env map for the agent task. Mirrors
// k8s.buildPodEnv: drops controller-only vars, remaps city/workdir paths to
// alloc-side /workspace, and folds in the projected Dolt env so the canonical
// GC_DOLT_* contract is consumed by agents unchanged.
//
// When doltServiceName is non-empty the controller skips Dolt env
// projection entirely; the agent's GC_DOLT_HOST / GC_DOLT_PORT come from
// a `nomadService` template rendered into secrets/dolt.env (see
// doltServiceTemplate and buildJob).
func buildAllocEnv(cfgEnv map[string]string, allocWorkDir, managedHost, managedPort, doltServiceName string) (map[string]string, error) {
	skip := map[string]bool{
		"GC_BEADS":               true,
		"GC_SESSION":             true,
		"GC_EVENTS":              true,
		"GC_K8S_DOLT_HOST":       true,
		"GC_K8S_DOLT_PORT":       true,
		"GC_DOLT_HOST":           true,
		"GC_DOLT_PORT":           true,
		"BEADS_DOLT_SERVER_HOST": true,
		"BEADS_DOLT_SERVER_PORT": true,
		// Controller-side home paths must not leak into the alloc: the alloc
		// runs as root (HOME=/root) or as a dynamic LINUX_USERNAME user, so a
		// projected HOME=/home/ckopsa fails `gc supervisor start`'s real-home
		// check inside initCityInAlloc. XDG_*_HOME are derived from HOME by
		// processenv.ProviderProcessPassthroughEnv and inherit the same
		// staleness. Let the alloc's shell set them from /etc/passwd.
		"HOME":            true,
		"XDG_CONFIG_HOME": true,
		"XDG_STATE_HOME":  true,
	}

	ctrlCity := controllerCityPath(cfgEnv)
	ctrlRuntimeDir := strings.TrimSpace(cfgEnv["GC_CITY_RUNTIME_DIR"])
	allocRuntimeDir := projectedAllocRuntimeDir(cfgEnv, ctrlCity)

	env := make(map[string]string, len(cfgEnv)+8)
	for k, v := range cfgEnv {
		if skip[k] {
			continue
		}
		val := v
		switch k {
		case "GC_CITY", "GC_CITY_PATH", "GC_CITY_ROOT":
			val = allocWorkspacePath
		case "GC_DIR":
			val = allocWorkDir
		case "GC_CITY_RUNTIME_DIR":
			val = allocRuntimeDir
		case "GC_CONTROL_DISPATCHER_TRACE_DEFAULT", "GC_PACK_STATE_DIR":
			val = projectControllerRuntimePathToAlloc(val, ctrlCity, ctrlRuntimeDir, allocRuntimeDir)
		case "GC_STORE_ROOT", "GC_RIG_ROOT", "BEADS_DIR", "GT_ROOT", "GC_PACK_DIR":
			val = remapControllerPathToAlloc(val, ctrlCity)
		}
		env[k] = val
	}

	// In service-discovery mode the Dolt host/port are unknown on the
	// controller side and arrive at alloc-start via a template; skip the
	// static projection so we don't bake stale or empty values into the
	// task env.
	if doltServiceName == "" {
		projectedDolt, err := projectedAllocDoltEnv(cfgEnv, managedHost, managedPort)
		if err != nil {
			return nil, err
		}
		// Deterministic insertion order matches k8s.buildPodEnv's sort and keeps
		// the resulting job spec stable across goroutines for fingerprint use.
		dKeys := make([]string, 0, len(projectedDolt))
		for k := range projectedDolt {
			dKeys = append(dKeys, k)
		}
		sort.Strings(dKeys)
		for _, k := range dKeys {
			env[k] = projectedDolt[k]
		}
	}

	env["GC_TMUX_SESSION"] = tmuxSession

	linuxUser := cfgEnv["LINUX_USERNAME"]
	if linuxUser != "" {
		env["CLAUDE_CONFIG_DIR"] = "/home/" + linuxUser + "/.claude"
	} else {
		env["CLAUDE_CONFIG_DIR"] = "/home/gcagent/.claude"
	}

	return env, nil
}

// buildResources builds a Nomad Resources block from provider defaults. Zero
// values are passed through as Nomad defaults (the api.NewTask canonicalize
// pass populates conservative minimums).
func buildResources(p *Provider) *api.Resources {
	r := &api.Resources{}
	if p.cpuMHz > 0 {
		r.CPU = intPtr(p.cpuMHz)
	}
	if p.memoryMB > 0 {
		r.MemoryMB = intPtr(p.memoryMB)
	}
	return r
}

// needsStaging mirrors k8s.needsStaging: returns true when the session config
// requires external file staging into /workspace before the agent starts.
func needsStaging(cfg runtime.Config, ctrlCity string) bool {
	if cfg.OverlayDir != "" {
		return true
	}
	if len(cfg.PackOverlayDirs) > 0 {
		return true
	}
	if len(cfg.CopyFiles) > 0 {
		return true
	}
	if cfg.WorkDir != "" && cfg.WorkDir != ctrlCity {
		return true
	}
	return false
}

// --- Path projection helpers (parallel to k8s/pod.go) ---

func controllerCityPath(cfgEnv map[string]string) string {
	ctrlCity := strings.TrimSpace(cfgEnv["GC_CITY"])
	if ctrlCity == "" {
		ctrlCity = strings.TrimSpace(cfgEnv["GC_CITY_PATH"])
	}
	if ctrlCity == "" {
		ctrlCity = strings.TrimSpace(cfgEnv["GC_CITY_ROOT"])
	}
	return ctrlCity
}

func remapControllerPathToAlloc(val, ctrlCity string) string {
	val = strings.TrimSpace(val)
	ctrlCity = strings.TrimSpace(ctrlCity)
	if val == "" || ctrlCity == "" {
		return val
	}
	if val == ctrlCity || strings.HasPrefix(val, ctrlCity+"/") {
		return allocWorkspacePath + val[len(ctrlCity):]
	}
	return val
}

func projectedAllocWorkDir(cfg runtime.Config) string {
	workDir := allocWorkspacePath
	ctrlCity := controllerCityPath(cfg.Env)
	if ctrlCity != "" && cfg.WorkDir != "" && cfg.WorkDir != ctrlCity {
		if rel, ok := strings.CutPrefix(cfg.WorkDir, ctrlCity+"/"); ok {
			workDir = allocWorkspacePath + "/" + rel
		}
	}
	return workDir
}

func projectedAllocRuntimeDir(cfgEnv map[string]string, ctrlCity string) string {
	runtimeDir := strings.TrimSpace(cfgEnv["GC_CITY_RUNTIME_DIR"])
	if runtimeDir == "" {
		return citylayout.RuntimeDataDir(allocWorkspacePath)
	}
	remapped := remapControllerPathToAlloc(runtimeDir, ctrlCity)
	if remapped != runtimeDir {
		return remapped
	}
	return citylayout.RuntimeDataDir(allocWorkspacePath)
}

func projectControllerRuntimePathToAlloc(path, ctrlCity, ctrlRuntimeDir, allocRuntimeDir string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return path
	}
	if remapped := remapControllerPathToAlloc(path, ctrlCity); remapped != path {
		return remapped
	}
	if ctrlRuntimeDir != "" && pathutil.PathWithin(ctrlRuntimeDir, path) {
		normalizedRoot := pathutil.NormalizePathForCompare(ctrlRuntimeDir)
		normalizedPath := pathutil.NormalizePathForCompare(path)
		rel, err := filepath.Rel(normalizedRoot, normalizedPath)
		if err == nil {
			if rel == "." {
				return allocRuntimeDir
			}
			return filepath.Join(allocRuntimeDir, rel)
		}
	}
	return path
}

// controllerLocalDoltHost matches k8s/pod.go: hosts that mean "the controller
// process's own loopback Dolt server" are rewritten to the in-cluster managed
// alias when projected into an alloc.
func controllerLocalDoltHost(host string) bool {
	host = strings.TrimSpace(strings.ToLower(host))
	switch host {
	case "", "127.0.0.1", "localhost", "0.0.0.0", "::1", "::":
		return true
	default:
		return false
	}
}

func projectedAllocDoltEnv(cfgEnv map[string]string, managedHost, managedPort string) (map[string]string, error) {
	host := strings.TrimSpace(cfgEnv["GC_DOLT_HOST"])
	port := strings.TrimSpace(cfgEnv["GC_DOLT_PORT"])
	managedHost = strings.TrimSpace(managedHost)
	managedPort = strings.TrimSpace(managedPort)
	if managedHost == "" {
		managedHost = allocManagedDoltHost
	}
	if managedPort == "" {
		managedPort = allocManagedDoltPort
	}

	switch {
	case host == "" && port == "":
		return map[string]string{}, nil
	case host != "" && port == "":
		return nil, fmt.Errorf("requires both GC_DOLT_HOST and GC_DOLT_PORT when GC_DOLT_HOST is set")
	case controllerLocalDoltHost(host):
		host = managedHost
		port = managedPort
	}

	return map[string]string{
		"GC_DOLT_HOST":           host,
		"GC_DOLT_PORT":           port,
		"BEADS_DOLT_SERVER_HOST": host,
		"BEADS_DOLT_SERVER_PORT": port,
	}, nil
}

// claudeCredentialsTemplate returns the Nomad Template block that renders
// the claude CLI credentials from a Nomad variable into the alloc's
// secrets/claude/.credentials.json file. The agent entrypoint's credCopy
// step then copies it into $HOME/.claude/ at task start, matching the
// K8s claude-credentials Secret mount pattern.
//
// The variable at `path` is expected to carry a `credentials_json` item
// whose value is the verbatim ~/.claude/.credentials.json content. The
// `with` guard makes the template render empty (rather than erroring) if
// the variable or item is absent, so jobs without seeded credentials
// still start cleanly — the agent then fails Claude auth in tmux instead
// of blocking placement.
func claudeCredentialsTemplate(path string) *api.Template {
	body := fmt.Sprintf(`{{ with nomadVar %q }}{{ .credentials_json }}{{ end }}`, path)
	return &api.Template{
		EmbeddedTmpl: stringPtr(body),
		DestPath:     stringPtr("secrets/claude/.credentials.json"),
		Perms:        stringPtr("0600"),
	}
}

// claudePassCliPATTemplate returns the Nomad Template block that renders a
// Proton Pass Personal Access Token from a Nomad variable as the
// PROTON_PASS_PERSONAL_ACCESS_TOKEN env var (Envvars=true) in the agent
// task. The in-alloc entrypoint then runs `pass-cli login` with that PAT
// and fetches Claude credentials directly from Proton Pass, in place of
// the direct-mount path used by claudeCredentialsTemplate.
//
// The variable at `path` is expected to carry an item `pat` whose value is
// the verbatim token. The `with` guard renders the var line empty (rather
// than erroring) when the variable or item is missing, so jobs without a
// seeded PAT still start cleanly — the agent then fails pass-cli login in
// tmux instead of blocking placement.
func claudePassCliPATTemplate(path string) *api.Template {
	body := fmt.Sprintf(`PROTON_PASS_PERSONAL_ACCESS_TOKEN="{{ with nomadVar %q }}{{ .pat }}{{ end }}"`+"\n", path)
	return &api.Template{
		EmbeddedTmpl: stringPtr(body),
		DestPath:     stringPtr("secrets/proton-pass-pat.env"),
		Envvars:      boolPtr(true),
		Perms:        stringPtr("0600"),
	}
}

// doltServiceTemplate returns the Nomad Template block that resolves a
// Dolt endpoint via Nomad-native service discovery and writes GC_DOLT_HOST
// / GC_DOLT_PORT into secrets/dolt.env, sourced as env (Envvars=true) so
// the agent task observes them in its environment exactly as if they had
// been projected statically by the controller.
//
// The BEADS_DOLT_SERVER_HOST / BEADS_DOLT_SERVER_PORT mirror matches
// projectedAllocDoltEnv's static-mode output. Without it, bd in the alloc
// has no env override and falls back to the staged .beads/dolt-server.port
// file (which carries the controller's local-laptop port).
//
// The template uses Nomad's `nomadService` function so the lookup hits the
// Nomad service catalog rather than Consul.
func doltServiceTemplate(name string) *api.Template {
	body := fmt.Sprintf(
		"GC_DOLT_HOST=\"{{ range nomadService %q }}{{ .Address }}{{ end }}\"\n"+
			"GC_DOLT_PORT=\"{{ range nomadService %q }}{{ .Port }}{{ end }}\"\n"+
			"BEADS_DOLT_SERVER_HOST=\"{{ range nomadService %q }}{{ .Address }}{{ end }}\"\n"+
			"BEADS_DOLT_SERVER_PORT=\"{{ range nomadService %q }}{{ .Port }}{{ end }}\"\n",
		name, name, name, name,
	)
	return &api.Template{
		EmbeddedTmpl: stringPtr(body),
		DestPath:     stringPtr("secrets/dolt.env"),
		Envvars:      boolPtr(true),
	}
}

// --- Small pointer helpers (Nomad's api uses pointer fields heavily). ---

func stringPtr(s string) *string { return &s }
func intPtr(i int) *int          { return &i }
func boolPtr(b bool) *bool       { return &b }

func durationPtr(d time.Duration) *time.Duration {
	if d <= 0 {
		return nil
	}
	return &d
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
