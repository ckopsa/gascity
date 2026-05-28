package nomad

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"

	"github.com/gastownhall/gascity/internal/runtime"
)

// extractMainTask returns the main agent task from a built job, failing the
// test if the structure isn't what we expect.
func extractMainTask(t *testing.T, job *api.Job) *api.Task {
	t.Helper()
	if len(job.TaskGroups) != 1 {
		t.Fatalf("want exactly 1 TaskGroup, got %d", len(job.TaskGroups))
	}
	tg := job.TaskGroups[0]
	for _, task := range tg.Tasks {
		if task.Name == taskNameAgent {
			return task
		}
	}
	t.Fatalf("no %q task in TaskGroup; tasks: %+v", taskNameAgent, tg.Tasks)
	return nil
}

func TestBuildJob_RequiresImage(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.image = ""
	_, err := buildJob("sess", runtime.Config{}, p)
	if err == nil {
		t.Fatal("buildJob succeeded without an image")
	}
}

func TestBuildJob_IDAndScheduling(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.region = "global"
	p.datacenters = []string{"dc1", "dc2"}
	p.namespace = "gc"
	p.jobPriority = 75

	job, err := buildJob("My_Session/01", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}

	if got, want := derefString(job.ID), "my-session-01"; got != want {
		t.Errorf("ID = %q, want %q", got, want)
	}
	if got, want := derefString(job.Name), "My_Session/01"; got != want {
		t.Errorf("Name = %q, want %q", got, want)
	}
	if got, want := derefString(job.Region), "global"; got != want {
		t.Errorf("Region = %q, want %q", got, want)
	}
	if got, want := derefString(job.Namespace), "gc"; got != want {
		t.Errorf("Namespace = %q, want %q", got, want)
	}
	if got, want := derefInt(job.Priority), 75; got != want {
		t.Errorf("Priority = %d, want %d", got, want)
	}
	if got, want := job.Datacenters, []string{"dc1", "dc2"}; !stringSliceEqual(got, want) {
		t.Errorf("Datacenters = %v, want %v", got, want)
	}
	if got, want := derefString(job.Type), api.JobTypeService; got != want {
		t.Errorf("Type = %q, want %q", got, want)
	}
}

func TestBuildJob_MetaFields(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	job, err := buildJob("sess", runtime.Config{Env: map[string]string{"GC_AGENT": "scribe"}}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}

	// Job-level meta carries the raw session name plus sanitized labels so
	// dashboards and `nomad job inspect` show enough to identify the
	// allocation without cross-referencing other state.
	if job.Meta["gc-session-name"] != "sess" {
		t.Errorf("job.Meta[gc-session-name] = %q, want %q", job.Meta["gc-session-name"], "sess")
	}
	if job.Meta["gc_session"] != "sess" {
		t.Errorf("job.Meta[gc_session] = %q, want %q", job.Meta["gc_session"], "sess")
	}
	if job.Meta["gc_agent"] != "scribe" {
		t.Errorf("job.Meta[gc_agent] = %q, want %q", job.Meta["gc_agent"], "scribe")
	}

	tg := job.TaskGroups[0]
	if tg.Meta["gc_session"] != "sess" {
		t.Errorf("tg.Meta[gc_session] = %q, want %q", tg.Meta["gc_session"], "sess")
	}
	if tg.Meta["gc_agent"] != "scribe" {
		t.Errorf("tg.Meta[gc_agent] = %q, want %q", tg.Meta["gc_agent"], "scribe")
	}

	main := extractMainTask(t, job)
	if main.Meta["gc_session"] != "sess" {
		t.Errorf("main.Meta[gc_session] = %q, want %q", main.Meta["gc_session"], "sess")
	}
}

func TestBuildJob_AgentNameFallbackOrder(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"GC_ALIAS preferred", map[string]string{"GC_ALIAS": "scribe", "GC_AGENT": "raw"}, "scribe"},
		{"GC_AGENT used when no alias", map[string]string{"GC_AGENT": "raw"}, "raw"},
		{"unknown when neither set", map[string]string{}, "unknown"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newProviderWithOps(newFakeNomadOps())
			job, err := buildJob("sess", runtime.Config{Env: tc.env}, p)
			if err != nil {
				t.Fatalf("buildJob: %v", err)
			}
			if got := job.Meta["gc_agent"]; got != tc.want {
				t.Errorf("gc_agent = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestBuildJob_MainTaskDriverAndConfig(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.image = "gc-agent:abc123"
	job, err := buildJob("sess", runtime.Config{Command: "/bin/bash"}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if main.Driver != "docker" {
		t.Errorf("Driver = %q, want docker", main.Driver)
	}
	if got, _ := main.Config["image"].(string); got != "gc-agent:abc123" {
		t.Errorf("Config[image] = %v, want gc-agent:abc123", main.Config["image"])
	}
	if got, _ := main.Config["command"].(string); got != "/bin/sh" {
		t.Errorf("Config[command] = %v, want /bin/sh", main.Config["command"])
	}
	args, _ := main.Config["args"].([]string)
	if len(args) != 2 || args[0] != "-c" {
		t.Fatalf("Config[args] = %v, want [-c <cmd>]", args)
	}
	// The entrypoint script base64-encodes the agent command and pipes it
	// through tmux new-session — verify both legs survived assembly so a
	// follow-up edit to the entrypoint can't silently drop the agent.
	if !strings.Contains(args[1], "tmux new-session -d -s "+tmuxSession) {
		t.Errorf("entrypoint missing tmux new-session: %s", args[1])
	}
	cmdB64 := base64.StdEncoding.EncodeToString([]byte("/bin/bash"))
	if !strings.Contains(args[1], cmdB64) {
		t.Errorf("entrypoint missing base64 command %q in: %s", cmdB64, args[1])
	}
}

func TestBuildJob_WorkspaceVolumeMount(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	vols, _ := main.Config["volumes"].([]string)
	want := allocSharedSourcePath + ":" + allocWorkspacePath
	found := false
	for _, v := range vols {
		if v == want {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("main task missing workspace volume %q; got %v", want, vols)
	}
}

func TestBuildJob_Resources(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.cpuMHz = 2000
	p.memoryMB = 4096
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if main.Resources == nil {
		t.Fatal("main.Resources is nil")
	}
	if got := derefInt(main.Resources.CPU); got != 2000 {
		t.Errorf("CPU = %d, want 2000", got)
	}
	if got := derefInt(main.Resources.MemoryMB); got != 4096 {
		t.Errorf("MemoryMB = %d, want 4096", got)
	}
}

func TestBuildJob_Resources_ZeroOmitsField(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.cpuMHz = 0
	p.memoryMB = 0
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if main.Resources.CPU != nil {
		t.Errorf("CPU = %v, want nil (zero value should omit field)", *main.Resources.CPU)
	}
	if main.Resources.MemoryMB != nil {
		t.Errorf("MemoryMB = %v, want nil (zero value should omit field)", *main.Resources.MemoryMB)
	}
}

func TestBuildJob_PrestartTask_WhenStagingNeeded(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{
		WorkDir:    "/city/rigs/scribe",
		OverlayDir: "/tmp/overlay",
		Env: map[string]string{
			"GC_CITY": "/city",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	tg := job.TaskGroups[0]
	var stage *api.Task
	for _, task := range tg.Tasks {
		if task.Name == taskNameStage {
			stage = task
		}
	}
	if stage == nil {
		t.Fatalf("expected prestart %q task; tasks: %+v", taskNameStage, tg.Tasks)
	}
	if stage.Lifecycle == nil || stage.Lifecycle.Hook != "prestart" {
		t.Errorf("stage.Lifecycle = %+v, want hook=prestart", stage.Lifecycle)
	}
	if stage.Lifecycle.Sidecar {
		t.Error("stage.Lifecycle.Sidecar = true, want false (run to completion)")
	}
	// The prestart task waits for an external staging signal — verify the
	// sentinel matches what le-nno1.5 will write so the two pieces line up.
	args, _ := stage.Config["args"].([]string)
	if len(args) != 2 || !strings.Contains(args[1], allocWorkspacePath+"/.gc-ready") {
		t.Errorf("stage args missing .gc-ready wait; got %v", args)
	}
}

func TestBuildJob_PrestartTask_SkippedWhenPrebaked(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.prebaked = true
	cfg := runtime.Config{
		WorkDir:    "/city/rigs/scribe",
		OverlayDir: "/tmp/overlay",
		Env:        map[string]string{"GC_CITY": "/city"},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	for _, task := range job.TaskGroups[0].Tasks {
		if task.Name == taskNameStage {
			t.Errorf("prebaked job has prestart staging task; tasks: %+v", job.TaskGroups[0].Tasks)
		}
	}
}

func TestBuildJob_PrestartTask_SkippedWhenNoStagingNeeded(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	// No OverlayDir, no CopyFiles, no rig WorkDir — buildPod's needsStaging
	// returns false, and so should ours.
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	if len(job.TaskGroups[0].Tasks) != 1 {
		t.Errorf("expected single main task, got %d tasks", len(job.TaskGroups[0].Tasks))
	}
}

func TestBuildJob_PrestartTask_HasSameVolumeMount(t *testing.T) {
	// The prestart task and main task must agree on /workspace so the
	// staging task writes where the main task reads.
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{CopyFiles: []runtime.CopyEntry{{Src: "/etc/foo", RelDst: "foo"}}}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	want := allocSharedSourcePath + ":" + allocWorkspacePath
	for _, task := range job.TaskGroups[0].Tasks {
		vols, _ := task.Config["volumes"].([]string)
		found := false
		for _, v := range vols {
			if v == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("task %q missing workspace volume mount; got %v", task.Name, vols)
		}
	}
}

func TestBuildJob_EnvProjection(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{
		Env: map[string]string{
			// Controller-only vars must be stripped.
			"GC_BEADS":   "should-be-dropped",
			"GC_SESSION": "should-be-dropped",
			"GC_EVENTS":  "should-be-dropped",
			// City/workdir vars must be remapped to /workspace.
			"GC_CITY":       "/city",
			"GC_CITY_PATH":  "/city",
			"GC_CITY_ROOT":  "/city",
			"GC_DIR":        "/city",
			"GC_STORE_ROOT": "/city/rigs/scribe",
			// Untouched vars pass through.
			"FOO": "bar",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	env := main.Env

	for _, dropped := range []string{"GC_BEADS", "GC_SESSION", "GC_EVENTS"} {
		if _, ok := env[dropped]; ok {
			t.Errorf("env[%s] should be dropped but is %q", dropped, env[dropped])
		}
	}
	for _, k := range []string{"GC_CITY", "GC_CITY_PATH", "GC_CITY_ROOT", "GC_DIR"} {
		if env[k] != allocWorkspacePath {
			t.Errorf("env[%s] = %q, want %q", k, env[k], allocWorkspacePath)
		}
	}
	if env["GC_STORE_ROOT"] != allocWorkspacePath+"/rigs/scribe" {
		t.Errorf("env[GC_STORE_ROOT] = %q, want %q", env["GC_STORE_ROOT"], allocWorkspacePath+"/rigs/scribe")
	}
	if env["FOO"] != "bar" {
		t.Errorf("env[FOO] = %q, want bar", env["FOO"])
	}
	// GC_TMUX_SESSION + CLAUDE_CONFIG_DIR are added implicitly so the
	// agent's tmux provider hits the same session name and Claude reads
	// its credentials from the right user home.
	if env["GC_TMUX_SESSION"] != tmuxSession {
		t.Errorf("env[GC_TMUX_SESSION] = %q, want %q", env["GC_TMUX_SESSION"], tmuxSession)
	}
	if env["CLAUDE_CONFIG_DIR"] != "/home/gcagent/.claude" {
		t.Errorf("env[CLAUDE_CONFIG_DIR] = %q, want %q", env["CLAUDE_CONFIG_DIR"], "/home/gcagent/.claude")
	}
}

func TestBuildJob_EnvProjection_ScrubsControllerHome(t *testing.T) {
	// The supervisor's controller-side HOME (e.g. /home/ckopsa) and the
	// XDG_*_HOME values processenv.ProviderProcessPassthroughEnv derives
	// from it must not flow into the alloc task env: the alloc runs as
	// root (HOME=/root) or a dynamic LINUX_USERNAME user, and the projected
	// path fails `gc supervisor start`'s real-home check inside
	// initCityInAlloc. Container shell sets HOME from /etc/passwd.
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{
		Env: map[string]string{
			"HOME":            "/home/ckopsa",
			"XDG_CONFIG_HOME": "/home/ckopsa/.config",
			"XDG_STATE_HOME":  "/home/ckopsa/.local/state",
			"FOO":             "bar",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	env := extractMainTask(t, job).Env
	for _, key := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"} {
		if v, ok := env[key]; ok {
			t.Errorf("env[%s] = %q; controller-side home path must not be projected into the alloc", key, v)
		}
	}
	if env["FOO"] != "bar" {
		t.Errorf("env[FOO] = %q, want bar (unrelated vars must still pass through)", env["FOO"])
	}
}

func TestBuildJob_EnvProjection_DynamicUser(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{Env: map[string]string{"LINUX_USERNAME": "scribe"}}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if main.Env["CLAUDE_CONFIG_DIR"] != "/home/scribe/.claude" {
		t.Errorf("CLAUDE_CONFIG_DIR = %q, want /home/scribe/.claude", main.Env["CLAUDE_CONFIG_DIR"])
	}
	// The entrypoint must include the user-creation snippet so the docker
	// image's root start can drop privileges into the named user.
	args, _ := main.Config["args"].([]string)
	if len(args) != 2 || !strings.Contains(args[1], `useradd -m -s /bin/bash "scribe"`) {
		t.Errorf("entrypoint missing useradd for scribe; got: %s", args[1])
	}
	if !strings.Contains(args[1], `su - scribe -c`) {
		t.Errorf("entrypoint missing su to scribe; got: %s", args[1])
	}
}

func TestBuildJob_DoltEnvProjection_LocalhostRemapsToManagedAlias(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.managedDoltHost = "dolt.service.consul"
	p.managedDoltPort = "3307"
	cfg := runtime.Config{
		Env: map[string]string{
			// Controller projection: a localhost Dolt means "use the managed
			// in-cluster alias inside the alloc."
			"GC_DOLT_HOST": "127.0.0.1",
			"GC_DOLT_PORT": "4242",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if got := main.Env["GC_DOLT_HOST"]; got != "dolt.service.consul" {
		t.Errorf("GC_DOLT_HOST = %q, want dolt.service.consul", got)
	}
	if got := main.Env["GC_DOLT_PORT"]; got != "3307" {
		t.Errorf("GC_DOLT_PORT = %q, want 3307", got)
	}
	// The legacy BEADS_DOLT_SERVER_* mirror exists for older agent images.
	if main.Env["BEADS_DOLT_SERVER_HOST"] != "dolt.service.consul" {
		t.Errorf("BEADS_DOLT_SERVER_HOST not projected")
	}
}

func TestBuildJob_DoltEnvProjection_ExplicitHostPreserved(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{
		Env: map[string]string{
			"GC_DOLT_HOST": "external-dolt.example.com",
			"GC_DOLT_PORT": "3307",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if got := main.Env["GC_DOLT_HOST"]; got != "external-dolt.example.com" {
		t.Errorf("GC_DOLT_HOST = %q, want external-dolt.example.com (explicit host should not be rewritten)", got)
	}
}

func TestBuildJob_DoltEnvProjection_HostWithoutPortErrors(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{
		Env: map[string]string{"GC_DOLT_HOST": "example.com"},
	}
	_, err := buildJob("sess", cfg, p)
	if err == nil {
		t.Fatal("buildJob succeeded with GC_DOLT_HOST but no GC_DOLT_PORT")
	}
}

func TestBuildJob_DoltServiceMode_AttachesTemplate(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	// Service mode: controller knows no static host/port; resolution happens
	// at alloc-start time via the rendered template.
	p.managedDoltHost = ""
	p.managedDoltPort = ""
	p.doltServiceName = "dolt"

	// A controller-side GC_DOLT_HOST/PORT must not leak into the alloc env
	// in service mode — the rendered template is the source of truth.
	cfg := runtime.Config{
		Env: map[string]string{
			"GC_DOLT_HOST": "127.0.0.1",
			"GC_DOLT_PORT": "4242",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}

	main := extractMainTask(t, job)
	if _, ok := main.Env["GC_DOLT_HOST"]; ok {
		t.Errorf("GC_DOLT_HOST = %q in static env; service mode must defer to template", main.Env["GC_DOLT_HOST"])
	}
	if _, ok := main.Env["GC_DOLT_PORT"]; ok {
		t.Errorf("GC_DOLT_PORT = %q in static env; service mode must defer to template", main.Env["GC_DOLT_PORT"])
	}
	if _, ok := main.Env["BEADS_DOLT_SERVER_HOST"]; ok {
		t.Errorf("BEADS_DOLT_SERVER_HOST = %q in static env; service mode must defer to template", main.Env["BEADS_DOLT_SERVER_HOST"])
	}

	if len(main.Templates) != 1 {
		t.Fatalf("len(Templates) = %d, want 1", len(main.Templates))
	}
	tmpl := main.Templates[0]
	if tmpl.DestPath == nil || *tmpl.DestPath != "secrets/dolt.env" {
		t.Errorf("DestPath = %v, want secrets/dolt.env", tmpl.DestPath)
	}
	if tmpl.Envvars == nil || !*tmpl.Envvars {
		t.Errorf("Envvars = %v, want true (template must export as env)", tmpl.Envvars)
	}
	if tmpl.EmbeddedTmpl == nil {
		t.Fatal("EmbeddedTmpl is nil")
	}
	body := *tmpl.EmbeddedTmpl
	if !strings.Contains(body, `nomadService "dolt"`) {
		t.Errorf("template body missing nomadService %q lookup; got: %s", "dolt", body)
	}
	if !strings.Contains(body, "GC_DOLT_HOST=") || !strings.Contains(body, "GC_DOLT_PORT=") {
		t.Errorf("template body missing GC_DOLT_HOST / GC_DOLT_PORT assignment; got: %s", body)
	}
	// The BEADS_DOLT_SERVER_* mirror must also be exported in service-discovery
	// mode; without it, bd in the alloc falls back to the staged
	// .beads/dolt-server.port file (controller-local port).
	if !strings.Contains(body, "BEADS_DOLT_SERVER_HOST=") || !strings.Contains(body, "BEADS_DOLT_SERVER_PORT=") {
		t.Errorf("template body missing BEADS_DOLT_SERVER_HOST / BEADS_DOLT_SERVER_PORT mirror; got: %s", body)
	}
}

func TestBuildJob_DoltStaticMode_ProjectsEnvNoTemplate(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	// Static mode: no service name; the controller projects host/port.
	p.managedDoltHost = "dolt.service.consul"
	p.managedDoltPort = "3307"
	p.doltServiceName = ""

	cfg := runtime.Config{
		Env: map[string]string{
			"GC_DOLT_HOST": "external-dolt.example.com",
			"GC_DOLT_PORT": "3307",
		},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}

	main := extractMainTask(t, job)
	if got := main.Env["GC_DOLT_HOST"]; got != "external-dolt.example.com" {
		t.Errorf("GC_DOLT_HOST = %q, want external-dolt.example.com", got)
	}
	if got := main.Env["GC_DOLT_PORT"]; got != "3307" {
		t.Errorf("GC_DOLT_PORT = %q, want 3307", got)
	}
	for _, tmpl := range main.Templates {
		if tmpl.DestPath != nil && *tmpl.DestPath == "secrets/dolt.env" {
			t.Errorf("static mode unexpectedly attached the dolt service template")
		}
	}
}

func TestBuildJob_SecretTemplatesAttached(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	tmplBody := `{{ with nomadVar "secrets/agents/protonpass" }}PROTONPASS_TOKEN={{ .token }}{{ end }}`
	p.secretTemplates = []*api.Template{{
		EmbeddedTmpl: stringPtr(tmplBody),
		DestPath:     stringPtr("secrets/protonpass.env"),
		Envvars:      boolPtr(true),
	}}
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if len(main.Templates) != 1 {
		t.Fatalf("len(Templates) = %d, want 1", len(main.Templates))
	}
	got := main.Templates[0]
	if got.EmbeddedTmpl == nil || *got.EmbeddedTmpl != tmplBody {
		t.Errorf("EmbeddedTmpl = %v, want %q", got.EmbeddedTmpl, tmplBody)
	}
	if got.DestPath == nil || *got.DestPath != "secrets/protonpass.env" {
		t.Errorf("DestPath = %v, want secrets/protonpass.env", got.DestPath)
	}
	if got.Envvars == nil || !*got.Envvars {
		t.Errorf("Envvars = %v, want true", got.Envvars)
	}
}

func TestBuildJob_ClaudeCredentialsTemplate(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.claudeCredentialsVar = "nomad/jobs/agents/claude"
	p.secretTemplates = []*api.Template{claudeCredentialsTemplate(p.claudeCredentialsVar)}

	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if len(main.Templates) != 1 {
		t.Fatalf("len(Templates) = %d, want 1", len(main.Templates))
	}
	got := main.Templates[0]
	if got.DestPath == nil || *got.DestPath != "secrets/claude/.credentials.json" {
		t.Errorf("DestPath = %v, want secrets/claude/.credentials.json", got.DestPath)
	}
	if got.EmbeddedTmpl == nil {
		t.Fatal("EmbeddedTmpl is nil")
	}
	body := *got.EmbeddedTmpl
	if !strings.Contains(body, `nomadVar "nomad/jobs/agents/claude"`) {
		t.Errorf("template body missing nomadVar lookup; got: %s", body)
	}
	if !strings.Contains(body, ".credentials_json") {
		t.Errorf("template body missing .credentials_json item access; got: %s", body)
	}
	if got.Perms == nil || *got.Perms != "0600" {
		t.Errorf("Perms = %v, want 0600 (credentials file must not be world-readable)", got.Perms)
	}
	// Envvars must NOT be set: the destination is a credentials file, not env.
	if got.Envvars != nil && *got.Envvars {
		t.Errorf("Envvars = true; credentials must render as a file, not env")
	}
}

func TestBuildJob_ClaudeCredentialsAndDoltServiceCoexist(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.managedDoltHost = ""
	p.managedDoltPort = ""
	p.doltServiceName = "dolt"
	p.claudeCredentialsVar = "nomad/jobs/agents/claude"
	p.secretTemplates = []*api.Template{claudeCredentialsTemplate(p.claudeCredentialsVar)}

	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if len(main.Templates) != 2 {
		t.Fatalf("len(Templates) = %d, want 2 (claude + dolt service)", len(main.Templates))
	}
	var sawClaude, sawDolt bool
	for _, tmpl := range main.Templates {
		switch {
		case tmpl.DestPath != nil && *tmpl.DestPath == "secrets/claude/.credentials.json":
			sawClaude = true
		case tmpl.DestPath != nil && *tmpl.DestPath == "secrets/dolt.env":
			sawDolt = true
		}
	}
	if !sawClaude {
		t.Error("missing claude credentials template")
	}
	if !sawDolt {
		t.Error("missing dolt service template")
	}
}

func TestBuildJob_NoSecretTemplates(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if len(main.Templates) != 0 {
		t.Errorf("expected no templates, got %d", len(main.Templates))
	}
}

func TestBuildJob_ClaudePassCliPATMode(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.claudePassCliPATVar = "nomad/jobs/agents/proton-pass"
	p.secretTemplates = []*api.Template{claudePassCliPATTemplate(p.claudePassCliPATVar)}

	job, err := buildJob("claude-le-foo", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)

	if len(main.Templates) != 1 {
		t.Fatalf("len(Templates) = %d, want 1", len(main.Templates))
	}
	tmpl := main.Templates[0]
	if tmpl.DestPath == nil || *tmpl.DestPath != "secrets/proton-pass-pat.env" {
		t.Errorf("DestPath = %v, want secrets/proton-pass-pat.env", tmpl.DestPath)
	}
	if tmpl.Envvars == nil || !*tmpl.Envvars {
		t.Errorf("Envvars = %v, want true", tmpl.Envvars)
	}

	if got := main.Env["PROTON_PASS_KEY_PROVIDER"]; got != "fs" {
		t.Errorf("env PROTON_PASS_KEY_PROVIDER = %q, want fs", got)
	}
	wantDir := "/tmp/pass-agent-" + SanitizeJobID("claude-le-foo")
	if got := main.Env["PROTON_PASS_SESSION_DIR"]; got != wantDir {
		t.Errorf("env PROTON_PASS_SESSION_DIR = %q, want %q", got, wantDir)
	}
}

// TestBuildAgentEntrypoint_DefaultBranchUsesCredCopy verifies that, with no
// per-job pass-cli configuration, the entrypoint emits the runtime
// PROTON_PASS_PERSONAL_ACCESS_TOKEN-driven branch and falls back to the
// pre-existing /secrets/claude/ direct copy when the PAT env var is unset.
// This pins the backwards-compat path described in le-pils.8 (direct-mount
// behavior unchanged when no PAT is wired) and locks the safe.directory
// guard that downstream git tooling depends on.
func TestBuildAgentEntrypoint_DefaultBranchUsesCredCopy(t *testing.T) {
	got := buildAgentEntrypoint(runtime.Config{}, "/workspace", "", false, defaultClaudePassCliVault, defaultClaudePassCliItem)

	// Runtime detection: the script must branch on the PAT env var rather
	// than baking a single mode into the job spec, so the same image can
	// serve both modes per le-pils.8.
	if !strings.Contains(got, `if [ -n "$PROTON_PASS_PERSONAL_ACCESS_TOKEN" ]; then`) {
		t.Errorf("entrypoint missing PAT env detection; got: %s", got)
	}
	// Direct-mount arm: must keep the legacy cp from /secrets/claude/ so
	// jobs using GC_NOMAD_CLAUDE_CREDENTIALS_VAR don't regress.
	if !strings.Contains(got, `cp -rL /secrets/claude/. $HOME/.claude/ 2>/dev/null`) {
		t.Errorf("entrypoint missing legacy credCopy in else branch; got: %s", got)
	}
	if !strings.Contains(got, `git config --global --add safe.directory '*' 2>/dev/null`) {
		t.Errorf("entrypoint missing git safe.directory guard; got: %s", got)
	}
}

// TestBuildAgentEntrypoint_PassCliBranchEmitsVaultAndItem verifies that the
// pass-cli arm contains the configured vault/item plus the PROTON_PASS_AGENT_REASON
// preamble the bead description requires, and that the credentials redirect
// targets $HOME/.claude/.credentials.json (matching the file the claude CLI
// reads at startup).
func TestBuildAgentEntrypoint_PassCliBranchEmitsVaultAndItem(t *testing.T) {
	got := buildAgentEntrypoint(runtime.Config{}, "/workspace", "", false, "rig-creds", "claude-credentials")

	wantSubstrings := []string{
		`pass-cli login >/dev/null 2>&1 || true`,
		`PROTON_PASS_AGENT_REASON='Agent startup: load Claude credentials'`,
		`pass-cli item view --vault-name 'rig-creds' --item-title 'claude-credentials' --field credentials`,
		`> "$HOME/.claude/.credentials.json"`,
		`chmod 700 "$HOME/.claude"`,
		`chmod 600 "$HOME/.claude/.credentials.json"`,
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(got, want) {
			t.Errorf("entrypoint missing %q; got: %s", want, got)
		}
	}
}

// TestBuildAgentEntrypoint_PassCliCustomVault verifies operator-supplied vault
// names propagate into the rendered script. The default ("agents") is fine for
// the rest of the fleet, but rig-local provisioning (e.g. dog, scribe) may want
// per-rig vaults; this test guards that path.
func TestBuildAgentEntrypoint_PassCliCustomVault(t *testing.T) {
	got := buildAgentEntrypoint(runtime.Config{}, "/workspace", "", false, "scribe-vault", "scribe-creds")

	want := `pass-cli item view --vault-name 'scribe-vault' --item-title 'scribe-creds' --field credentials`
	if !strings.Contains(got, want) {
		t.Errorf("custom vault/item not threaded into pass-cli view; got: %s", got)
	}
	// And the unrelated direct-mount fallback should still be present so
	// rigs that opt out of pass-cli (no PAT) continue to work.
	if !strings.Contains(got, `cp -rL /secrets/claude/. $HOME/.claude/`) {
		t.Errorf("custom-vault build dropped direct-mount fallback; got: %s", got)
	}
}

// TestBuildJob_PassCliEntrypointWiredFromProvider exercises the build path
// end-to-end: a Provider configured for pass-cli mode (claudePassCliPATVar set
// with vault/item overrides) must emit a main task whose args[1] contains the
// pass-cli view command with the operator-chosen vault/item. This protects
// against future refactors that drop the pass-cli plumbing out of buildJob.
func TestBuildJob_PassCliEntrypointWiredFromProvider(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.claudePassCliPATVar = "nomad/jobs/agents/proton-pass"
	p.claudePassCliVault = "rig-creds"
	p.claudePassCliItem = "claude-credentials"
	p.secretTemplates = []*api.Template{claudePassCliPATTemplate(p.claudePassCliPATVar)}

	job, err := buildJob("claude-le-foo", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	args, _ := main.Config["args"].([]string)
	if len(args) != 2 {
		t.Fatalf("Config[args] = %v, want 2 entries", args)
	}

	want := `pass-cli item view --vault-name 'rig-creds' --item-title 'claude-credentials' --field credentials`
	if !strings.Contains(args[1], want) {
		t.Errorf("main task entrypoint missing pass-cli view command; got: %s", args[1])
	}
	if !strings.Contains(args[1], `if [ -n "$PROTON_PASS_PERSONAL_ACCESS_TOKEN" ]; then`) {
		t.Errorf("main task entrypoint missing runtime PAT detection; got: %s", args[1])
	}
}

func TestBuildJob_NoPATModeOmitsStaticEnv(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	job, err := buildJob("claude-le-foo", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if _, ok := main.Env["PROTON_PASS_KEY_PROVIDER"]; ok {
		t.Error("PROTON_PASS_KEY_PROVIDER should not be projected when PAT mode off")
	}
	if _, ok := main.Env["PROTON_PASS_SESSION_DIR"]; ok {
		t.Error("PROTON_PASS_SESSION_DIR should not be projected when PAT mode off")
	}
}

func TestBuildJob_ServiceRegistration(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.serviceName = "gc-agent-scribe"
	p.serviceTags = []string{"scribe", "voice"}
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	tg := job.TaskGroups[0]
	if len(tg.Services) != 1 {
		t.Fatalf("len(Services) = %d, want 1", len(tg.Services))
	}
	svc := tg.Services[0]
	if svc.Name != "gc-agent-scribe" {
		t.Errorf("Service.Name = %q, want gc-agent-scribe", svc.Name)
	}
	if svc.Provider != "nomad" {
		t.Errorf("Service.Provider = %q, want nomad", svc.Provider)
	}
	if svc.TaskName != taskNameAgent {
		t.Errorf("Service.TaskName = %q, want %q", svc.TaskName, taskNameAgent)
	}
	wantTags := map[string]bool{"gc-agent": true, "scribe": true, "voice": true}
	for _, tag := range svc.Tags {
		delete(wantTags, tag)
	}
	if len(wantTags) > 0 {
		t.Errorf("Service.Tags missing %v; got %v", wantTags, svc.Tags)
	}
}

func TestBuildJob_NoServiceWhenUnconfigured(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	if len(job.TaskGroups[0].Services) != 0 {
		t.Errorf("expected no Services when serviceName is empty, got %d", len(job.TaskGroups[0].Services))
	}
}

func TestBuildJob_KillTimeoutPropagates(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.killTimeout = 30 * time.Second
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if main.KillTimeout == nil {
		t.Fatal("KillTimeout = nil, want 30s")
	}
	if *main.KillTimeout != 30*time.Second {
		t.Errorf("KillTimeout = %v, want 30s", *main.KillTimeout)
	}
	if main.KillSignal != "SIGINT" {
		t.Errorf("KillSignal = %q, want SIGINT (matches K8s Interrupt semantics)", main.KillSignal)
	}
}

func TestBuildJob_EphemeralDiskSizing(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.diskMB = 2048
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	tg := job.TaskGroups[0]
	if tg.EphemeralDisk == nil {
		t.Fatal("EphemeralDisk = nil")
	}
	if derefInt(tg.EphemeralDisk.SizeMB) != 2048 {
		t.Errorf("EphemeralDisk.SizeMB = %d, want 2048", derefInt(tg.EphemeralDisk.SizeMB))
	}
	// Sticky/Migrate must be explicitly off: agent allocs are single-use,
	// and a sticky disk would let stale workspace state leak into the next
	// session that happens to land on the same node.
	if derefBool(tg.EphemeralDisk.Sticky) {
		t.Error("EphemeralDisk.Sticky = true, want false")
	}
	if derefBool(tg.EphemeralDisk.Migrate) {
		t.Error("EphemeralDisk.Migrate = true, want false")
	}
}

func TestBuildJob_EphemeralDiskMinimumSize(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.diskMB = 100 // below the floor
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	if got := derefInt(job.TaskGroups[0].EphemeralDisk.SizeMB); got < 300 {
		t.Errorf("EphemeralDisk.SizeMB = %d, want at least 300 (minimum floor)", got)
	}
}

func TestBuildJob_AllocWorkDirRespectsRigSubdir(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	cfg := runtime.Config{
		WorkDir: "/city/rigs/scribe",
		Env:     map[string]string{"GC_CITY": "/city"},
	}
	job, err := buildJob("sess", cfg, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	main := extractMainTask(t, job)
	if got, _ := main.Config["work_dir"].(string); got != "/workspace/rigs/scribe" {
		t.Errorf("Config[work_dir] = %q, want /workspace/rigs/scribe", got)
	}
}

func TestBuildJob_DefaultDatacentersWildcard(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.datacenters = nil
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	if !stringSliceEqual(job.Datacenters, []string{"*"}) {
		t.Errorf("Datacenters = %v, want [*] (default wildcard)", job.Datacenters)
	}
}

func TestBuildJob_NodePoolSetWhenConfigured(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.nodePool = "arm64"
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	if got, want := derefString(job.NodePool), "arm64"; got != want {
		t.Errorf("NodePool = %q, want %q", got, want)
	}
}

func TestBuildJob_NodePoolNilWhenUnset(t *testing.T) {
	p := newProviderWithOps(newFakeNomadOps())
	p.nodePool = ""
	job, err := buildJob("sess", runtime.Config{}, p)
	if err != nil {
		t.Fatalf("buildJob: %v", err)
	}
	if job.NodePool != nil {
		t.Errorf("NodePool = %q, want nil (Nomad picks cluster default)", derefString(job.NodePool))
	}
}

// --- helpers ---
//
// derefString lives in fake.go; tests reuse it for unwrapping the *string
// fields api.Job uses for ID/Name/Type/Namespace.

func derefInt(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

func derefBool(p *bool) bool {
	if p == nil {
		return false
	}
	return *p
}

func stringSliceEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
