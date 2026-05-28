package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gastownhall/gascity/internal/fsys"
)

// TestNamedSessionEffectiveProvider_OverrideWinsOverCityDefault verifies that
// a named_session whose own session.provider is set takes precedence over the
// city-level [session].provider. This is the migration knob that lets a single
// agent (e.g. scribe) opt into Nomad without forcing the whole city to switch
// runtimes.
func TestNamedSessionEffectiveProvider_OverrideWinsOverCityDefault(t *testing.T) {
	city := &City{Session: SessionConfig{Provider: "tmux"}}
	ns := &NamedSession{
		Name:     "scribe",
		Template: "scribe",
		Session:  SessionConfig{Provider: "nomad"},
	}
	// Pass a non-nil env lookup that returns empty so the env-var layer is
	// exercised but doesn't shadow the override.
	got := ns.EffectiveProvider(city, func(string) string { return "" })
	if got != "nomad" {
		t.Fatalf("EffectiveProvider = %q, want %q", got, "nomad")
	}
}

// TestNamedSessionEffectiveProvider_InheritsCityDefault verifies that a
// named_session without a session.provider override returns the city-level
// provider unchanged.
func TestNamedSessionEffectiveProvider_InheritsCityDefault(t *testing.T) {
	city := &City{Session: SessionConfig{Provider: "tmux"}}
	ns := &NamedSession{Name: "scribe", Template: "scribe"}
	got := ns.EffectiveProvider(city, func(string) string { return "" })
	if got != "tmux" {
		t.Fatalf("EffectiveProvider = %q, want %q (city default)", got, "tmux")
	}
}

// TestNamedSessionEffectiveProvider_EnvVarOverridesBoth verifies the
// established GC_SESSION env-var override still wins over both the
// named_session override and the city default. Operators rely on GC_SESSION
// to force a runtime backend at supervisor start (e.g. "fake" in tests).
func TestNamedSessionEffectiveProvider_EnvVarOverridesBoth(t *testing.T) {
	city := &City{Session: SessionConfig{Provider: "tmux"}}
	ns := &NamedSession{
		Name:     "scribe",
		Template: "scribe",
		Session:  SessionConfig{Provider: "nomad"},
	}
	got := ns.EffectiveProvider(city, func(key string) string {
		if key == "GC_SESSION" {
			return "fake"
		}
		return ""
	})
	if got != "fake" {
		t.Fatalf("EffectiveProvider with GC_SESSION=fake = %q, want %q", got, "fake")
	}
}

// TestNamedSessionEffectiveProvider_NilEnvLookupSkipsEnvLayer verifies the
// envLookup=nil case used by config-only resolution paths (no env-var
// precedence applied).
func TestNamedSessionEffectiveProvider_NilEnvLookupSkipsEnvLayer(t *testing.T) {
	city := &City{Session: SessionConfig{Provider: "tmux"}}
	ns := &NamedSession{
		Name:     "scribe",
		Template: "scribe",
		Session:  SessionConfig{Provider: "nomad"},
	}
	got := ns.EffectiveProvider(city, nil)
	if got != "nomad" {
		t.Fatalf("EffectiveProvider(nil envLookup) = %q, want %q", got, "nomad")
	}
}

// TestNamedSessionEffectiveSessionConfig_LayersNonEmptyOverrides confirms that
// scalar override fields in the named_session's session block win over the
// city's SessionConfig while unset fields inherit.
func TestNamedSessionEffectiveSessionConfig_LayersNonEmptyOverrides(t *testing.T) {
	city := &City{Session: SessionConfig{
		Provider:     "tmux",
		Socket:       "city-socket",
		SetupTimeout: "10s",
	}}
	ns := &NamedSession{
		Name:     "scribe",
		Template: "scribe",
		Session: SessionConfig{
			Provider: "nomad",
			// SetupTimeout left empty: should inherit city's "10s"
			// Socket left empty: should inherit city's "city-socket"
		},
	}
	got := ns.EffectiveSessionConfig(city)
	if got.Provider != "nomad" {
		t.Errorf("Provider = %q, want %q", got.Provider, "nomad")
	}
	if got.SetupTimeout != "10s" {
		t.Errorf("SetupTimeout = %q, want %q (inherited from city)", got.SetupTimeout, "10s")
	}
	if got.Socket != "city-socket" {
		t.Errorf("Socket = %q, want %q (inherited from city)", got.Socket, "city-socket")
	}
}

// TestNamedSessionEffectiveSessionConfig_NomadOverrideReplacesBlock confirms
// that providing any Nomad override fields replaces the city's Nomad block
// wholesale. This documents the wholesale-replacement semantics for nested
// runtime-specific blocks (K8s, Nomad, ACP) so a partial override doesn't
// silently inherit conflicting fields from the city block.
func TestNamedSessionEffectiveSessionConfig_NomadOverrideReplacesBlock(t *testing.T) {
	city := &City{Session: SessionConfig{
		Provider: "tmux",
		Nomad: NomadConfig{
			Namespace: "default",
			Image:     "city-image:v1",
		},
	}}
	ns := &NamedSession{
		Name:     "scribe",
		Template: "scribe",
		Session: SessionConfig{
			Provider: "nomad",
			Nomad: NomadConfig{
				Image: "scribe-image:v2",
			},
		},
	}
	got := ns.EffectiveSessionConfig(city)
	if got.Nomad.Image != "scribe-image:v2" {
		t.Errorf("Nomad.Image = %q, want %q", got.Nomad.Image, "scribe-image:v2")
	}
	if got.Nomad.Namespace != "" {
		t.Errorf("Nomad.Namespace = %q, want empty (wholesale replacement)", got.Nomad.Namespace)
	}
}

// TestNamedSessionEffectiveSessionConfig_NilNamedSession returns the city
// SessionConfig unchanged. Covers the receiver-nil branch.
func TestNamedSessionEffectiveSessionConfig_NilNamedSession(t *testing.T) {
	city := &City{Session: SessionConfig{Provider: "tmux"}}
	var ns *NamedSession
	got := ns.EffectiveSessionConfig(city)
	if got.Provider != "tmux" {
		t.Fatalf("Provider = %q, want %q", got.Provider, "tmux")
	}
}

// TestNamedSessionSessionOverride_LoadsFromTOML verifies that the TOML decoder
// accepts a `[named_session.session]` override block — the table doesn't show
// up as undecoded — and that the loaded NamedSession carries the override
// through LoadWithIncludes.
func TestNamedSessionSessionOverride_LoadsFromTOML(t *testing.T) {
	cityPath := filepath.Join(t.TempDir(), "city.toml")
	configText := `[workspace]
name = "test-city"

[session]
provider = "tmux"

[[agent]]
name = "scribe"
start_command = "true"
max_active_sessions = 2

[[named_session]]
name = "scribe"
template = "scribe"

[named_session.session]
provider = "nomad"
`
	if err := os.WriteFile(cityPath, []byte(configText), 0o644); err != nil {
		t.Fatalf("WriteFile(city.toml): %v", err)
	}

	cfg, _, err := LoadWithIncludes(fsys.OSFS{}, cityPath)
	if err != nil {
		t.Fatalf("LoadWithIncludes(city.toml): %v", err)
	}
	if cfg.Session.Provider != "tmux" {
		t.Fatalf("city Session.Provider = %q, want %q", cfg.Session.Provider, "tmux")
	}
	if len(cfg.NamedSessions) != 1 {
		t.Fatalf("len(NamedSessions) = %d, want 1", len(cfg.NamedSessions))
	}
	ns := cfg.NamedSessions[0]
	if got := ns.Session.Provider; got != "nomad" {
		t.Fatalf("named_session.Session.Provider = %q, want %q", got, "nomad")
	}
	if got := ns.EffectiveProvider(cfg, func(string) string { return "" }); got != "nomad" {
		t.Fatalf("EffectiveProvider after TOML load = %q, want %q", got, "nomad")
	}
}
