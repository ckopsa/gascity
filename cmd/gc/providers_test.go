package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/agent"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/runtime/sessionmux"
)

func TestTmuxConfigFromSessionDefaultsSocketToCityName(t *testing.T) {
	sc := config.SessionConfig{}

	cfg := tmuxConfigFromSession(sc, "city", "/tmp/city-a")
	if cfg.SocketName != "city" {
		t.Fatalf("SocketName = %q, want %q", cfg.SocketName, "city")
	}
}

func TestTmuxConfigFromSessionPreservesExplicitSocket(t *testing.T) {
	sc := config.SessionConfig{Socket: "custom-socket"}

	cfg := tmuxConfigFromSession(sc, "city", "/tmp/city-a")
	if cfg.SocketName != "custom-socket" {
		t.Fatalf("SocketName = %q, want %q", cfg.SocketName, "custom-socket")
	}
}

func TestSessionProviderContextForCityUsesTargetCityAndEnvOverride(t *testing.T) {
	t.Setenv("GC_SESSION", "subprocess")

	cfg := &config.City{
		Workspace: config.Workspace{
			Name:            "bright-lights",
			SessionTemplate: "{{.Agent}}",
		},
		Session: config.SessionConfig{
			Provider: "tmux",
			Socket:   "from-config",
		},
		Agents: []config.Agent{
			{Name: "mayor"},
		},
	}

	ctx := sessionProviderContextForCity(cfg, "/tmp/city-a", os.Getenv("GC_SESSION"))
	if ctx.cityPath != "/tmp/city-a" {
		t.Fatalf("cityPath = %q, want %q", ctx.cityPath, "/tmp/city-a")
	}
	if ctx.cityName != "bright-lights" {
		t.Fatalf("cityName = %q, want %q", ctx.cityName, "bright-lights")
	}
	if ctx.providerName != "subprocess" {
		t.Fatalf("providerName = %q, want %q", ctx.providerName, "subprocess")
	}
	if ctx.sessionTemplate != "{{.Agent}}" {
		t.Fatalf("sessionTemplate = %q, want %q", ctx.sessionTemplate, "{{.Agent}}")
	}
	if len(ctx.agents) != 1 || ctx.agents[0].Name != "mayor" {
		t.Fatalf("agents = %#v, want mayor", ctx.agents)
	}
}

func TestRawBeadsProviderNormalizesManagedExecEnv(t *testing.T) {
	cityPath := t.TempDir()
	t.Setenv("GC_BEADS", "exec:"+gcBeadsBdScriptPath(cityPath))

	if got := rawBeadsProvider(cityPath); got != "bd" {
		t.Fatalf("rawBeadsProvider() = %q, want bd", got)
	}
}

func TestRawBeadsProviderNormalizesLegacyManagedExecEnv(t *testing.T) {
	cityPath := t.TempDir()
	t.Setenv("GC_BEADS", "exec:"+filepath.Join(cityPath, ".gc", "scripts", "gc-beads-bd.sh"))

	if got := rawBeadsProvider(cityPath); got != "bd" {
		t.Fatalf("rawBeadsProvider() = %q, want bd", got)
	}
}

func TestRawBeadsProviderPreservesCustomExecOverride(t *testing.T) {
	t.Setenv("GC_BEADS", "exec:/tmp/custom-beads")

	if got := rawBeadsProvider(t.TempDir()); got != "exec:/tmp/custom-beads" {
		t.Fatalf("rawBeadsProvider() = %q, want custom exec override", got)
	}
}

func TestRawBeadsProviderForScopePreservesExplicitEnvOverride(t *testing.T) {
	cityDir := t.TempDir()
	rigDir := filepath.Join(cityDir, "frontend")
	if err := os.MkdirAll(filepath.Join(rigDir, ".beads"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`[workspace]
name = "demo"

[beads]
provider = "bd"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rigDir, ".beads", "metadata.json"), []byte(`{"database":"dolt","backend":"dolt","dolt_mode":"embedded","dolt_database":"fe"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GC_BEADS", "file")

	if got := rawBeadsProviderForScope(rigDir, cityDir); got != "file" {
		t.Fatalf("rawBeadsProviderForScope() = %q, want explicit env override", got)
	}
}

func TestRawBeadsProviderForScopePreservesCustomExecProvider(t *testing.T) {
	cityDir := t.TempDir()
	rigDir := filepath.Join(cityDir, "frontend")
	if err := os.MkdirAll(filepath.Join(rigDir, ".beads"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`[workspace]
name = "demo"

[beads]
provider = "exec:/tmp/custom-beads"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rigDir, ".beads", "metadata.json"), []byte(`{"database":"dolt","backend":"dolt","dolt_mode":"embedded","dolt_database":"fe"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	if got := rawBeadsProviderForScope(rigDir, cityDir); got != "exec:/tmp/custom-beads" {
		t.Fatalf("rawBeadsProviderForScope() = %q, want custom exec provider", got)
	}
}

func TestRawBeadsProviderForScopeKeepsSessionOverrideScoped(t *testing.T) {
	cityDir := t.TempDir()
	rigDir := filepath.Join(cityDir, "frontend")
	if err := os.MkdirAll(filepath.Join(rigDir, ".beads"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`[workspace]
name = "demo"

[beads]
provider = "file"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rigDir, ".beads", "metadata.json"), []byte(`{"database":"dolt","backend":"dolt","dolt_mode":"embedded","dolt_database":"fe"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GC_BEADS", "bd")
	t.Setenv("GC_BEADS_SCOPE_ROOT", rigDir)

	if got := rawBeadsProviderForScope(rigDir, cityDir); got != "bd" {
		t.Fatalf("rawBeadsProviderForScope(rig) = %q, want bd", got)
	}
	if got := rawBeadsProviderForScope(cityDir, cityDir); got != "file" {
		t.Fatalf("rawBeadsProviderForScope(city) = %q, want file outside scoped override", got)
	}
	if got := beadsProvider(cityDir); got != "file" {
		t.Fatalf("beadsProvider(city) = %q, want file outside scoped override", got)
	}
}

func TestRawBeadsProviderForScopeIgnoresConfigYamlWithoutMetadata(t *testing.T) {
	cityDir := t.TempDir()
	rigDir := filepath.Join(cityDir, "frontend")
	if err := os.MkdirAll(filepath.Join(rigDir, ".beads"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`[workspace]
name = "demo"

[beads]
provider = "file"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rigDir, ".beads", "config.yaml"), []byte("issue_prefix: fe\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if got := rawBeadsProviderForScope(rigDir, cityDir); got != "file" {
		t.Fatalf("rawBeadsProviderForScope() = %q, want city provider without bd metadata", got)
	}
}

func TestRawBeadsProviderForScopePrefersBdMetadataOverFileMarker(t *testing.T) {
	cityDir := t.TempDir()
	rigDir := filepath.Join(cityDir, "frontend")
	if err := os.MkdirAll(filepath.Join(rigDir, ".beads"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(rigDir, ".gc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`[workspace]
name = "demo"

[beads]
provider = "file"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rigDir, ".beads", "metadata.json"), []byte(`{"database":"dolt","backend":"dolt","dolt_mode":"embedded","dolt_database":"fe"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rigDir, ".gc", "beads.json"), []byte("[]\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if got := rawBeadsProviderForScope(rigDir, cityDir); got != "bd" {
		t.Fatalf("rawBeadsProviderForScope() = %q, want bd metadata to outrank stale file marker", got)
	}
}

func TestConfiguredACPSessionNames_UsesProvidedSnapshot(t *testing.T) {
	snapshot := newSessionBeadSnapshot([]beads.Bead{{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel, "agent:reviewer"},
		Metadata: map[string]string{
			"template":     "reviewer",
			"agent_name":   "reviewer",
			"session_name": "custom-reviewer",
		},
	}})

	agents := []config.Agent{
		{Name: "reviewer", Session: "acp"},
		{Name: "witness", Session: "acp"},
		{Name: "mayor"},
	}

	got := configuredACPSessionNames(snapshot, "city", "", nil, agents)
	want := []string{
		"custom-reviewer",
		agent.SessionNameFor("city", "witness", ""),
	}
	if len(got) != len(want) {
		t.Fatalf("configuredACPSessionNames len = %d, want %d (%v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("configuredACPSessionNames[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestSessionBeadSnapshotFindSessionNameByNamedIdentity(t *testing.T) {
	snapshot := newSessionBeadSnapshot([]beads.Bead{{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":                  "reviewer-template",
			"configured_named_identity": "reviewer",
			"session_name":              "custom-reviewer",
		},
	}})

	if got := snapshot.FindSessionNameByNamedIdentity("reviewer"); got != "custom-reviewer" {
		t.Fatalf("FindSessionNameByNamedIdentity(reviewer) = %q, want %q", got, "custom-reviewer")
	}
}

func TestConfiguredACPRouteNames_IncludeNamedSessionRuntimeNames(t *testing.T) {
	cfg := &config.City{
		Workspace: config.Workspace{
			Name: "test-city",
		},
		Agents: []config.Agent{
			{Name: "reviewer-template", Session: "acp"},
			{Name: "mayor"},
		},
		NamedSessions: []config.NamedSession{
			{Name: "reviewer", Template: "reviewer-template"},
		},
	}

	t.Run("deterministic fallback", func(t *testing.T) {
		got := configuredACPRouteNames(nil, "test-city", cfg)
		want := []string{
			agent.SessionNameFor("test-city", "reviewer-template", ""),
			config.NamedSessionRuntimeName("test-city", cfg.Workspace, "reviewer"),
		}
		if len(got) != len(want) {
			t.Fatalf("configuredACPRouteNames len = %d, want %d (%v)", len(got), len(want), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("configuredACPRouteNames[%d] = %q, want %q", i, got[i], want[i])
			}
		}
	})

	t.Run("snapshot override", func(t *testing.T) {
		snapshot := newSessionBeadSnapshot([]beads.Bead{{
			Type:   sessionBeadType,
			Labels: []string{sessionBeadLabel},
			Metadata: map[string]string{
				"template":                  "reviewer-template",
				"configured_named_identity": "reviewer",
				"session_name":              "custom-reviewer",
			},
		}})

		got := configuredACPRouteNames(snapshot, "test-city", cfg)
		want := []string{"custom-reviewer"}
		if len(got) != len(want) {
			t.Fatalf("configuredACPRouteNames len = %d, want %d (%v)", len(got), len(want), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("configuredACPRouteNames[%d] = %q, want %q", i, got[i], want[i])
			}
		}
	})
}

func TestConfiguredACPRouteNames_IncludeObservedACPProviderSessions(t *testing.T) {
	snapshot := newSessionBeadSnapshot([]beads.Bead{{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":     "opencode",
			"provider":     "opencode",
			"transport":    "acp",
			"session_name": "provider-session",
		},
	}})

	got := configuredACPRouteNames(snapshot, "test-city", nil)
	if len(got) != 1 || got[0] != "provider-session" {
		t.Fatalf("configuredACPRouteNames() = %v, want [provider-session]", got)
	}
}

func TestConfiguredACPRouteNames_IncludeLegacyObservedACPProviderSessionsWithoutTransportMetadata(t *testing.T) {
	cfg := &config.City{
		Workspace: config.Workspace{Name: "test-city"},
		Providers: map[string]config.ProviderSpec{
			"opencode": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}
	snapshot := newSessionBeadSnapshot([]beads.Bead{{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":     "opencode",
			"provider":     "opencode",
			"command":      "/bin/echo acp",
			"session_name": "provider-session",
		},
	}})

	got := configuredACPRouteNames(snapshot, "test-city", cfg)
	if len(got) != 1 || got[0] != "provider-session" {
		t.Fatalf("configuredACPRouteNames() = %v, want [provider-session]", got)
	}
}

func TestConfiguredACPRouteNames_IncludeLegacyObservedCustomACPProviderSessionsWithoutTransportMetadata(t *testing.T) {
	cfg := &config.City{
		Workspace: config.Workspace{Name: "test-city"},
		Providers: map[string]config.ProviderSpec{
			"custom-acp": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}
	snapshot := newSessionBeadSnapshot([]beads.Bead{{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":     "custom-acp",
			"provider":     "custom-acp",
			"command":      "/bin/echo acp",
			"session_name": "provider-session",
		},
	}})

	got := configuredACPRouteNames(snapshot, "test-city", cfg)
	if len(got) != 1 || got[0] != "provider-session" {
		t.Fatalf("configuredACPRouteNames() = %v, want [provider-session]", got)
	}
}

func TestNewSessionProvider_PreregistersACPBeadAndLegacyNames(t *testing.T) {
	t.Setenv("GC_BEADS", "file")
	t.Setenv("GC_SESSION", "fake")

	cityDir := t.TempDir()
	t.Setenv("GC_CITY", cityDir)
	writeACPRouteCityTOML(t, cityDir, "test-city")

	store, err := openCityStoreAt(cityDir)
	if err != nil {
		t.Fatalf("openCityStoreAt: %v", err)
	}
	if _, err := store.Create(beads.Bead{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel, "agent:reviewer"},
		Metadata: map[string]string{
			"template":     "reviewer",
			"agent_name":   "reviewer",
			"session_name": "custom-reviewer",
		},
	}); err != nil {
		t.Fatalf("Create(session bead): %v", err)
	}

	sp := newSessionProvider()

	if err := sp.Attach("custom-reviewer"); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(custom-reviewer) error = %v, want ACP transport error", err)
	}

	witnessName := agent.SessionNameFor("test-city", "witness", "")
	if err := sp.Attach(witnessName); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(%q) error = %v, want ACP transport error", witnessName, err)
	}

	mayorName := agent.SessionNameFor("test-city", "mayor", "")
	if err := sp.Attach(mayorName); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("Attach(%q) error = %v, want fake-provider not found", mayorName, err)
	}
}

func TestEventsProviderNameUsesMergedCityConfig(t *testing.T) {
	cityDir := t.TempDir()
	t.Setenv("GC_EVENTS", "")
	t.Setenv("GC_CITY", cityDir)
	t.Setenv("GC_CITY_PATH", "")
	t.Setenv("GC_CITY_ROOT", "")
	t.Setenv("GC_RIG", "")

	oldCityFlag, oldRigFlag := cityFlag, rigFlag
	cityFlag, rigFlag = "", ""
	t.Cleanup(func() {
		cityFlag = oldCityFlag
		rigFlag = oldRigFlag
	})

	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`
include = ["infra.toml"]

[workspace]
name = "test-city"

[events]
provider = "fake"
`), 0o644); err != nil {
		t.Fatalf("write city.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "infra.toml"), []byte(`
[events]
provider = "fail"
`), 0o644); err != nil {
		t.Fatalf("write infra.toml: %v", err)
	}

	if got := eventsProviderName(); got != "fail" {
		t.Fatalf("eventsProviderName() = %q, want included provider %q", got, "fail")
	}
}

func TestOpenCityEventsProviderUsesMergedCityConfig(t *testing.T) {
	cityDir := t.TempDir()
	t.Setenv("GC_EVENTS", "")
	t.Setenv("GC_CITY", cityDir)
	t.Setenv("GC_CITY_PATH", "")
	t.Setenv("GC_CITY_ROOT", "")
	t.Setenv("GC_RIG", "")

	oldCityFlag, oldRigFlag := cityFlag, rigFlag
	cityFlag, rigFlag = "", ""
	t.Cleanup(func() {
		cityFlag = oldCityFlag
		rigFlag = oldRigFlag
	})

	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`
include = ["infra.toml"]

[workspace]
name = "test-city"

[events]
provider = "fail"
`), 0o644); err != nil {
		t.Fatalf("write city.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cityDir, "infra.toml"), []byte(`
[events]
provider = "fake"
`), 0o644); err != nil {
		t.Fatalf("write infra.toml: %v", err)
	}

	var stderr strings.Builder
	ep, code := openCityEventsProvider(&stderr, "test")
	if code != 0 || ep == nil {
		t.Fatalf("openCityEventsProvider() code = %d, provider nil = %t, stderr = %q", code, ep == nil, stderr.String())
	}
	t.Cleanup(func() { _ = ep.Close() })

	if _, err := ep.List(events.Filter{}); err != nil {
		t.Fatalf("openCityEventsProvider() did not use included fake provider: %v", err)
	}
}

func TestEventsProviderNamePrefersEnvOverCityConfig(t *testing.T) {
	cityDir := t.TempDir()
	t.Setenv("GC_EVENTS", "fake")
	t.Setenv("GC_CITY", cityDir)
	t.Setenv("GC_CITY_PATH", "")
	t.Setenv("GC_CITY_ROOT", "")
	t.Setenv("GC_RIG", "")

	oldCityFlag, oldRigFlag := cityFlag, rigFlag
	cityFlag, rigFlag = "", ""
	t.Cleanup(func() {
		cityFlag = oldCityFlag
		rigFlag = oldRigFlag
	})

	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`
[workspace]
name = "test-city"

[events]
provider = "fail"
`), 0o644); err != nil {
		t.Fatalf("write city.toml: %v", err)
	}

	if got := eventsProviderName(); got != "fake" {
		t.Fatalf("eventsProviderName() = %q, want env provider %q", got, "fake")
	}
}

func TestEventsProviderNameFallsBackOnMalformedCityTOML(t *testing.T) {
	cityDir := t.TempDir()
	t.Setenv("GC_EVENTS", "")
	t.Setenv("GC_CITY", cityDir)
	t.Setenv("GC_CITY_PATH", "")
	t.Setenv("GC_CITY_ROOT", "")
	t.Setenv("GC_RIG", "")

	oldCityFlag, oldRigFlag := cityFlag, rigFlag
	cityFlag, rigFlag = "", ""
	t.Cleanup(func() {
		cityFlag = oldCityFlag
		rigFlag = oldRigFlag
	})

	if err := os.WriteFile(filepath.Join(cityDir, "city.toml"), []byte(`invalid ][`), 0o644); err != nil {
		t.Fatalf("write city.toml: %v", err)
	}

	if got := eventsProviderName(); got != "" {
		t.Fatalf("eventsProviderName() = %q, want empty fallback", got)
	}
}

func TestNewSessionProvider_PreregistersACPNamedSessionRuntimeName(t *testing.T) {
	t.Setenv("GC_BEADS", "file")
	t.Setenv("GC_SESSION", "fake")

	cityDir := t.TempDir()
	t.Setenv("GC_CITY", cityDir)
	writeACPNamedSessionRouteCityTOML(t, cityDir, "test-city")

	sp := newSessionProvider()
	namedRuntime := config.NamedSessionRuntimeName("test-city", config.Workspace{}, "reviewer")
	if err := sp.Attach(namedRuntime); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(%q) error = %v, want ACP transport error", namedRuntime, err)
	}
}

func TestNewSessionProvider_PreregistersProviderDefaultACPNamedSessionRuntimeName(t *testing.T) {
	t.Setenv("GC_BEADS", "file")
	t.Setenv("GC_SESSION", "fake")

	cityDir := t.TempDir()
	t.Setenv("GC_CITY", cityDir)
	writeProviderDefaultACPNamedSessionRouteCityTOML(t, cityDir, "test-city")

	sp := newSessionProvider()
	namedRuntime := config.NamedSessionRuntimeName("test-city", config.Workspace{}, "reviewer")
	if err := sp.Attach(namedRuntime); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(%q) error = %v, want ACP transport error", namedRuntime, err)
	}
}

func TestNewSessionProviderWrapsACPProvidersWithoutACPAgents(t *testing.T) {
	ctx := sessionProviderContextForCity(&config.City{
		Workspace: config.Workspace{
			Name:     "test-city",
			Provider: "opencode",
		},
		Providers: map[string]config.ProviderSpec{
			"opencode": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}, t.TempDir(), "fake")

	sp := newSessionProviderFromContext(ctx, nil)
	if _, ok := sp.(interface{ RouteACP(string) }); !ok {
		t.Fatalf("provider = %T, want ACP-routing wrapper", sp)
	}
}

func TestNewSessionProviderWrapsCustomACPProvidersWithExplicitACPConfig(t *testing.T) {
	ctx := sessionProviderContextForCity(&config.City{
		Workspace: config.Workspace{
			Name:     "test-city",
			Provider: "custom-acp",
		},
		Providers: map[string]config.ProviderSpec{
			"custom-acp": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}, t.TempDir(), "fake")

	sp := newSessionProviderFromContext(ctx, nil)
	if _, ok := sp.(interface{ RouteACP(string) }); !ok {
		t.Fatalf("provider = %T, want ACP-routing wrapper", sp)
	}
}

func TestNewSessionProviderIgnoresACPInitFailureForUnusedACPProviders(t *testing.T) {
	oldBuild := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldBuild })
	buildSessionProviderByName = func(name string, sc config.SessionConfig, cityName, cityPath string) (runtime.Provider, error) {
		if name == "acp" {
			return nil, errors.New("acp unavailable")
		}
		return oldBuild(name, sc, cityName, cityPath)
	}

	ctx := sessionProviderContextForCity(&config.City{
		Workspace: config.Workspace{
			Name:     "test-city",
			Provider: "opencode",
		},
		Providers: map[string]config.ProviderSpec{
			"opencode": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}, t.TempDir(), "fake")

	sp, err := newSessionProviderFromContextWithError(ctx, nil)
	if err != nil {
		t.Fatalf("newSessionProviderFromContextWithError: %v", err)
	}
	if _, ok := sp.(interface{ RouteACP(string) }); ok {
		t.Fatalf("provider = %T, want plain provider fallback when ACP is unavailable", sp)
	}
}

func TestNewSessionProviderRequiresACPInitForACPAgents(t *testing.T) {
	oldBuild := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldBuild })
	buildSessionProviderByName = func(name string, sc config.SessionConfig, cityName, cityPath string) (runtime.Provider, error) {
		if name == "acp" {
			return nil, errors.New("acp unavailable")
		}
		return oldBuild(name, sc, cityName, cityPath)
	}

	ctx := sessionProviderContextForCity(&config.City{
		Workspace: config.Workspace{
			Name: "test-city",
		},
		Agents: []config.Agent{
			{Name: "worker", Provider: "opencode", Session: "acp"},
		},
		Providers: map[string]config.ProviderSpec{
			"opencode": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}, t.TempDir(), "fake")

	if _, err := newSessionProviderFromContextWithError(ctx, nil); err == nil {
		t.Fatal("newSessionProviderFromContextWithError() error = nil, want ACP init failure")
	}
}

func TestNewSessionProviderRequiresACPInitForImplicitACPTemplates(t *testing.T) {
	oldBuild := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldBuild })
	buildSessionProviderByName = func(name string, sc config.SessionConfig, cityName, cityPath string) (runtime.Provider, error) {
		if name == "acp" {
			return nil, errors.New("acp unavailable")
		}
		return oldBuild(name, sc, cityName, cityPath)
	}

	ctx := sessionProviderContextForCity(&config.City{
		Workspace: config.Workspace{
			Name: "test-city",
		},
		Agents: []config.Agent{
			{Name: "worker", Provider: "custom-acp"},
		},
		Providers: map[string]config.ProviderSpec{
			"custom-acp": {
				Command:     "/bin/echo",
				PathCheck:   "true",
				SupportsACP: boolPtr(true),
				ACPCommand:  "/bin/echo",
				ACPArgs:     []string{"acp"},
			},
		},
	}, t.TempDir(), "fake")

	if _, err := newSessionProviderFromContextWithError(ctx, nil); err == nil {
		t.Fatal("newSessionProviderFromContextWithError() error = nil, want ACP init failure")
	}
}

func TestNewSessionProviderRoutesObservedACPProviderSessionsWithoutACPAgents(t *testing.T) {
	t.Setenv("GC_BEADS", "file")
	t.Setenv("GC_SESSION", "fake")

	cityDir := t.TempDir()
	t.Setenv("GC_CITY", cityDir)
	writeACPProviderRouteCityTOML(t, cityDir, "test-city")

	store, err := openCityStoreAt(cityDir)
	if err != nil {
		t.Fatalf("openCityStoreAt: %v", err)
	}
	if _, err := store.Create(beads.Bead{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":     "opencode",
			"provider":     "opencode",
			"transport":    "acp",
			"session_name": "provider-session",
		},
	}); err != nil {
		t.Fatalf("Create(provider session bead): %v", err)
	}

	sp := newSessionProvider()
	if err := sp.Attach("provider-session"); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(provider-session) error = %v, want ACP transport error", err)
	}
}

func TestNewSessionProviderRoutesLegacyObservedACPProviderSessionsWithoutTransportMetadata(t *testing.T) {
	t.Setenv("GC_BEADS", "file")
	t.Setenv("GC_SESSION", "fake")

	cityDir := t.TempDir()
	t.Setenv("GC_CITY", cityDir)
	writeACPProviderRouteCityTOML(t, cityDir, "test-city")

	store, err := openCityStoreAt(cityDir)
	if err != nil {
		t.Fatalf("openCityStoreAt: %v", err)
	}
	if _, err := store.Create(beads.Bead{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":     "opencode",
			"provider":     "opencode",
			"command":      "/bin/echo acp",
			"session_name": "provider-session",
		},
	}); err != nil {
		t.Fatalf("Create(provider session bead): %v", err)
	}

	sp := newSessionProvider()
	if err := sp.Attach("provider-session"); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(provider-session) error = %v, want ACP transport error", err)
	}
}

func TestLoadProviderSessionSnapshotLoadsStoreWithoutACPAgents(t *testing.T) {
	oldOpen := openSessionProviderStore
	t.Cleanup(func() { openSessionProviderStore = oldOpen })

	calls := 0
	openSessionProviderStore = func(string) (beads.Store, error) {
		calls++
		return beads.NewMemStore(), nil
	}

	snapshot := loadProviderSessionSnapshot(sessionProviderContext{
		providerName: "tmux",
		cityPath:     "/tmp/city",
		agents: []config.Agent{
			{Name: "mayor"},
		},
	})
	if snapshot == nil {
		t.Fatal("loadProviderSessionSnapshot() = nil, want empty snapshot")
	}
	if calls != 1 {
		t.Fatalf("openSessionProviderStore called %d times, want 1", calls)
	}
}

func TestStatusSessionProviderSkipsSessionSnapshot(t *testing.T) {
	oldOpen := openSessionProviderStore
	t.Cleanup(func() { openSessionProviderStore = oldOpen })

	calls := 0
	openSessionProviderStore = func(string) (beads.Store, error) {
		calls++
		return nil, errors.New("session snapshot should not load for status")
	}

	sp := newStatusSessionProviderForCity(&config.City{
		Workspace: config.Workspace{Name: "city"},
		Session:   config.SessionConfig{Provider: "subprocess"},
	}, "/tmp/city")
	if sp == nil {
		t.Fatal("newStatusSessionProviderForCity() = nil")
	}
	if calls != 0 {
		t.Fatalf("openSessionProviderStore called %d times, want 0", calls)
	}
}

func TestStatusSessionProviderUsesProvidedSnapshotToWrapObservedACPSessions(t *testing.T) {
	oldBuild := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldBuild })

	defaultSP := runtime.NewFake()
	acpSP := runtime.NewFake()
	buildSessionProviderByName = func(name string, _ config.SessionConfig, _, _ string) (runtime.Provider, error) {
		if name == "acp" {
			return acpSP, nil
		}
		return defaultSP, nil
	}

	cfg := &config.City{
		Workspace: config.Workspace{Name: "city"},
		Session:   config.SessionConfig{Provider: "fake"},
		Agents:    []config.Agent{{Name: "mayor"}},
	}
	snapshot := newSessionBeadSnapshot([]beads.Bead{{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"template":     "orphan-acp",
			"transport":    "acp",
			"session_name": "provider-session",
		},
	}})

	sp := newStatusSessionProviderForCityWithSnapshot(cfg, t.TempDir(), snapshot)
	if err := sp.Attach("provider-session"); err == nil || !strings.Contains(err.Error(), "ACP transport") {
		t.Fatalf("Attach(provider-session) error = %v, want ACP transport error from snapshot-backed wrapper", err)
	}
}

func TestLoadProviderSessionSnapshotLoadsOpenACPAgents(t *testing.T) {
	oldOpen := openSessionProviderStore
	t.Cleanup(func() { openSessionProviderStore = oldOpen })

	store := beads.NewMemStore()
	if _, err := store.Create(beads.Bead{
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel, "agent:reviewer"},
		Metadata: map[string]string{
			"template":     "reviewer",
			"agent_name":   "reviewer",
			"session_name": "custom-reviewer",
		},
	}); err != nil {
		t.Fatalf("Create(session bead): %v", err)
	}

	calls := 0
	openSessionProviderStore = func(string) (beads.Store, error) {
		calls++
		return store, nil
	}

	snapshot := loadProviderSessionSnapshot(sessionProviderContext{
		providerName: "tmux",
		cityPath:     "/tmp/city",
		agents: []config.Agent{
			{Name: "reviewer", Session: "acp"},
		},
	})
	if calls != 1 {
		t.Fatalf("openSessionProviderStore called %d times, want 1", calls)
	}
	if snapshot == nil {
		t.Fatal("loadProviderSessionSnapshot() = nil, want snapshot")
	}
	if got := snapshot.FindSessionNameByTemplate("reviewer"); got != "custom-reviewer" {
		t.Fatalf("snapshot.FindSessionNameByTemplate(reviewer) = %q, want %q", got, "custom-reviewer")
	}
}

// TestNewSessionProvider_NamedSessionOverrideMuxesDistinctBackends covers
// the per-agent provider override end-to-end at the runtime resolver
// layer: a city declares provider="fake" with one named_session that
// overrides session.provider="subprocess". The resulting provider must
// be a sessionmux that routes the overridden session to a backend built
// for "subprocess" while every other session still goes to the city
// default "fake" backend — and Start calls on both names within the same
// tick must instantiate sessions on the respective backends.
func TestNewSessionProvider_NamedSessionOverrideMuxesDistinctBackends(t *testing.T) {
	oldBuild := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldBuild })

	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	buildCalls := map[string]int{}
	buildSessionProviderByName = func(name string, _ config.SessionConfig, _, _ string) (runtime.Provider, error) {
		buildCalls[name]++
		switch name {
		case "fake":
			return defaultSP, nil
		case "subprocess":
			return overrideSP, nil
		}
		return nil, errors.New("unexpected provider name: " + name)
	}

	cfg := &config.City{
		Workspace: config.Workspace{Name: "mixed-city"},
		Session:   config.SessionConfig{Provider: "fake"},
		Agents: []config.Agent{
			{Name: "dog"},
			{Name: "mentor"},
		},
		NamedSessions: []config.NamedSession{
			{
				Name:     "dog",
				Template: "dog",
				Session:  config.SessionConfig{Provider: "subprocess"},
			},
		},
	}

	ctx := sessionProviderContextForCity(cfg, t.TempDir(), "fake")
	sp, err := newSessionProviderFromContextWithError(ctx, nil)
	if err != nil {
		t.Fatalf("newSessionProviderFromContextWithError: %v", err)
	}

	mux, ok := sp.(*sessionmux.Provider)
	if !ok {
		t.Fatalf("provider = %T, want *sessionmux.Provider when a named_session overrides the city default", sp)
	}

	if buildCalls["fake"] != 1 {
		t.Fatalf("fake provider built %d times, want 1", buildCalls["fake"])
	}
	if buildCalls["subprocess"] != 1 {
		t.Fatalf("subprocess provider built %d times, want 1 (per-session override)", buildCalls["subprocess"])
	}

	overrideName := config.NamedSessionRuntimeName("mixed-city", cfg.Workspace, "dog")
	if mux.RoutedBackend(overrideName) != overrideSP {
		t.Fatalf("RoutedBackend(%q) did not point at the override backend", overrideName)
	}

	mentorName := config.NamedSessionRuntimeName("mixed-city", cfg.Workspace, "mentor")
	if mux.RoutedBackend(mentorName) != nil {
		t.Fatalf("non-overridden session %q should route to default (nil RoutedBackend), got %T", mentorName, mux.RoutedBackend(mentorName))
	}

	if err := sp.Start(context.Background(), overrideName, runtime.Config{}); err != nil {
		t.Fatalf("Start(%q): %v", overrideName, err)
	}
	if err := sp.Start(context.Background(), mentorName, runtime.Config{}); err != nil {
		t.Fatalf("Start(%q): %v", mentorName, err)
	}

	if !overrideSP.IsRunning(overrideName) {
		t.Fatalf("override session %q not started on subprocess backend", overrideName)
	}
	if defaultSP.IsRunning(overrideName) {
		t.Fatalf("override session %q leaked to default backend", overrideName)
	}
	if !defaultSP.IsRunning(mentorName) {
		t.Fatalf("default session %q not started on fake backend", mentorName)
	}
	if overrideSP.IsRunning(mentorName) {
		t.Fatalf("default session %q leaked to subprocess backend", mentorName)
	}
}

// TestNewSessionProvider_NoOverridesReturnsPlainDefault asserts the
// fast path: when no named_session declares an override, the mux is
// not introduced — the city default provider is returned unchanged so
// cities without per-session divergence pay no indirection cost.
func TestNewSessionProvider_NoOverridesReturnsPlainDefault(t *testing.T) {
	oldBuild := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldBuild })

	defaultSP := runtime.NewFake()
	buildSessionProviderByName = func(name string, _ config.SessionConfig, _, _ string) (runtime.Provider, error) {
		if name != "fake" {
			return nil, errors.New("unexpected provider name: " + name)
		}
		return defaultSP, nil
	}

	cfg := &config.City{
		Workspace: config.Workspace{Name: "plain-city"},
		Session:   config.SessionConfig{Provider: "fake"},
		Agents:    []config.Agent{{Name: "mayor"}},
		NamedSessions: []config.NamedSession{
			{Name: "mayor", Template: "mayor"}, // No override block.
		},
	}

	ctx := sessionProviderContextForCity(cfg, t.TempDir(), "fake")
	sp, err := newSessionProviderFromContextWithError(ctx, nil)
	if err != nil {
		t.Fatalf("newSessionProviderFromContextWithError: %v", err)
	}
	if sp != defaultSP {
		t.Fatalf("provider = %T, want the plain default (no mux wrap when overrides absent)", sp)
	}
}

// TestEffectiveProviderForAgent_ResolutionPrecedence covers the
// per-agent helper that all production sites (skill_supervisor,
// template_resolve, mcp_integration) now consult instead of the
// city-level cfg.Session.Provider field.
func TestEffectiveProviderForAgent_ResolutionPrecedence(t *testing.T) {
	cfg := &config.City{
		Session: config.SessionConfig{Provider: "tmux"},
		Agents: []config.Agent{
			{Name: "dog"},
			{Name: "mentor"},
		},
		NamedSessions: []config.NamedSession{
			{
				Name:     "dog",
				Template: "dog",
				Session:  config.SessionConfig{Provider: "nomad"},
			},
		},
	}

	t.Run("override applies to matched agent", func(t *testing.T) {
		got := effectiveProviderForAgent(cfg, &cfg.Agents[0])
		if got != "nomad" {
			t.Fatalf("dog effective provider = %q, want nomad (per-session override)", got)
		}
	})

	t.Run("unmatched agent falls back to city default", func(t *testing.T) {
		got := effectiveProviderForAgent(cfg, &cfg.Agents[1])
		if got != "tmux" {
			t.Fatalf("mentor effective provider = %q, want tmux (no override → city default)", got)
		}
	})

	t.Run("GC_SESSION env wins over all", func(t *testing.T) {
		t.Setenv("GC_SESSION", "subprocess")
		got := effectiveProviderForAgent(cfg, &cfg.Agents[0])
		if got != "subprocess" {
			t.Fatalf("env override produced %q, want subprocess", got)
		}
	})

	t.Run("nil city returns env when set, else empty", func(t *testing.T) {
		if err := os.Unsetenv("GC_SESSION"); err != nil {
			t.Fatalf("Unsetenv(GC_SESSION): %v", err)
		}
		if got := effectiveProviderForAgent(nil, &cfg.Agents[0]); got != "" {
			t.Fatalf("nil cfg without env = %q, want empty", got)
		}
		t.Setenv("GC_SESSION", "exec:/usr/bin/true")
		if got := effectiveProviderForAgent(nil, &cfg.Agents[0]); got != "exec:/usr/bin/true" {
			t.Fatalf("nil cfg with env = %q, want env value", got)
		}
	})
}

// TestEffectiveNamedSessionProviders_TopologyDiff covers the helper
// the hot-reload path uses to detect when the per-session override
// topology has changed between two configs.
func TestEffectiveNamedSessionProviders_TopologyDiff(t *testing.T) {
	mk := func(overrides map[string]string) *config.City {
		cfg := &config.City{
			Workspace: config.Workspace{Name: "c"},
			Session:   config.SessionConfig{Provider: "tmux"},
		}
		for name, prov := range overrides {
			cfg.NamedSessions = append(cfg.NamedSessions, config.NamedSession{
				Name:     name,
				Template: name,
				Session:  config.SessionConfig{Provider: prov},
			})
		}
		return cfg
	}

	envEmpty := func(string) string { return "" }

	old := effectiveNamedSessionProviders(mk(map[string]string{"dog": "nomad"}), "c", "tmux", envEmpty)
	next := effectiveNamedSessionProviders(mk(map[string]string{"dog": "nomad", "scribe": "subprocess"}), "c", "tmux", envEmpty)
	changed := diffOverrideSessions(old, next)
	if len(changed) != 1 {
		t.Fatalf("diff len = %d, want 1 (scribe added)", len(changed))
	}
	wantScribe := config.NamedSessionRuntimeName("c", config.Workspace{Name: "c"}, "scribe")
	if changed[0] != wantScribe {
		t.Fatalf("diff[0] = %q, want %q", changed[0], wantScribe)
	}

	// Same topology → no changes.
	if diff := diffOverrideSessions(next, next); diff != nil {
		t.Fatalf("identity diff = %v, want nil", diff)
	}

	// Provider flip on existing override is detected.
	flipped := effectiveNamedSessionProviders(
		mk(map[string]string{"dog": "subprocess"}), "c", "tmux", envEmpty,
	)
	if diff := diffOverrideSessions(old, flipped); len(diff) != 1 {
		t.Fatalf("flip diff = %v, want 1 entry", diff)
	}

	// Overrides equal to city default are not included.
	noOverride := effectiveNamedSessionProviders(
		mk(map[string]string{"dog": "tmux"}), "c", "tmux", envEmpty,
	)
	if len(noOverride) != 0 {
		t.Fatalf("override matching city default counted: %v", noOverride)
	}
}

func writeACPRouteCityTOML(t *testing.T, dir, cityName string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".gc"), 0o755); err != nil {
		t.Fatalf("MkdirAll(.gc): %v", err)
	}
	data := []byte(`[workspace]
name = "` + cityName + `"

[beads]
provider = "file"

[[agent]]
name = "reviewer"
provider = "claude"
start_command = "echo"
session = "acp"

[[agent]]
name = "witness"
provider = "claude"
start_command = "echo"
session = "acp"

[[agent]]
name = "mayor"
provider = "claude"
start_command = "echo"
`)
	if err := os.WriteFile(filepath.Join(dir, "city.toml"), data, 0o644); err != nil {
		t.Fatalf("WriteFile(city.toml): %v", err)
	}
}

func writeACPNamedSessionRouteCityTOML(t *testing.T, dir, cityName string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".gc"), 0o755); err != nil {
		t.Fatalf("MkdirAll(.gc): %v", err)
	}
	data := []byte(`[workspace]
name = "` + cityName + `"

[beads]
provider = "file"

[[agent]]
name = "reviewer-template"
provider = "claude"
start_command = "echo"
session = "acp"

[[named_session]]
name = "reviewer"
template = "reviewer-template"

[[agent]]
name = "mayor"
provider = "claude"
start_command = "echo"
`)
	if err := os.WriteFile(filepath.Join(dir, "city.toml"), data, 0o644); err != nil {
		t.Fatalf("WriteFile(city.toml): %v", err)
	}
}

func writeProviderDefaultACPNamedSessionRouteCityTOML(t *testing.T, dir, cityName string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".gc"), 0o755); err != nil {
		t.Fatalf("MkdirAll(.gc): %v", err)
	}
	data := []byte(`[workspace]
name = "` + cityName + `"

[beads]
provider = "file"

[[agent]]
name = "reviewer"
provider = "custom-acp"

[[named_session]]
template = "reviewer"

[providers.custom-acp]
command = "/bin/echo"
path_check = "true"
supports_acp = true
acp_command = "/bin/echo"
acp_args = ["acp"]
`)
	if err := os.WriteFile(filepath.Join(dir, "city.toml"), data, 0o644); err != nil {
		t.Fatalf("WriteFile(city.toml): %v", err)
	}
}

func writeACPProviderRouteCityTOML(t *testing.T, dir, cityName string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".gc"), 0o755); err != nil {
		t.Fatalf("MkdirAll(.gc): %v", err)
	}
	data := []byte(`[workspace]
name = "` + cityName + `"

[beads]
provider = "file"

[[agent]]
name = "mayor"
provider = "codex"
start_command = "echo"

[providers.opencode]
command = "/bin/echo"
path_check = "true"
supports_acp = true
acp_command = "/bin/echo"
acp_args = ["acp"]
`)
	if err := os.WriteFile(filepath.Join(dir, "city.toml"), data, 0o644); err != nil {
		t.Fatalf("WriteFile(city.toml): %v", err)
	}
}
