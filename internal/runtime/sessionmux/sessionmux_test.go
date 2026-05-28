package sessionmux

import (
	"context"
	"errors"
	"testing"

	"github.com/gastownhall/gascity/internal/runtime"
)

var _ runtime.Provider = (*Provider)(nil)

func TestRouteFallsBackToDefault(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)

	if got := p.route("dog"); got != defaultSP {
		t.Fatalf("unregistered session should route to default, got %p", got)
	}
	if got := p.route("scribe"); got != overrideSP {
		t.Fatalf("registered session should route to override, got %p", got)
	}
}

func TestUnrouteClearsRoute(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)
	p.Unroute("scribe")

	if got := p.route("scribe"); got != defaultSP {
		t.Fatalf("after Unroute, session should fall back to default, got %p", got)
	}
}

func TestRouteToNilDeletesEntry(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)
	p.RouteTo("scribe", nil)

	if got := p.route("scribe"); got != defaultSP {
		t.Fatalf("RouteTo(nil) should clear the entry, got %p", got)
	}
}

func TestStartDispatchesToRoutedBackend(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)

	if err := p.Start(context.Background(), "scribe", runtime.Config{}); err != nil {
		t.Fatalf("Start scribe: %v", err)
	}
	if err := p.Start(context.Background(), "dog", runtime.Config{}); err != nil {
		t.Fatalf("Start dog: %v", err)
	}

	if !overrideSP.IsRunning("scribe") {
		t.Fatal("scribe should be running on override backend")
	}
	if !defaultSP.IsRunning("dog") {
		t.Fatal("dog should be running on default backend")
	}
	if defaultSP.IsRunning("scribe") {
		t.Fatal("scribe should not be on default backend")
	}
	if overrideSP.IsRunning("dog") {
		t.Fatal("dog should not be on override backend")
	}
}

func TestStopClearsRouteOnSuccess(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)
	if err := p.Start(context.Background(), "scribe", runtime.Config{}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := p.Stop("scribe"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if p.RoutedBackend("scribe") != nil {
		t.Fatal("Stop should clear route on success")
	}
}

func TestIsRunningFallsThroughBackends(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)

	// Start scribe on the override.
	if err := p.Start(context.Background(), "scribe", runtime.Config{}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Drop the route — should still see it via fall-through.
	p.Unroute("scribe")
	if !p.IsRunning("scribe") {
		t.Fatal("IsRunning should fall through to other backends when primary doesn't know")
	}
}

func TestListRunningMergesAllBackends(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)

	if err := p.Start(context.Background(), "dog", runtime.Config{}); err != nil {
		t.Fatalf("Start dog: %v", err)
	}
	if err := p.Start(context.Background(), "scribe", runtime.Config{}); err != nil {
		t.Fatalf("Start scribe: %v", err)
	}

	names, err := p.ListRunning("")
	if err != nil {
		t.Fatalf("ListRunning: %v", err)
	}
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	if !got["dog"] || !got["scribe"] {
		t.Fatalf("ListRunning = %v, want dog + scribe", names)
	}
}

func TestRoutedSessionsSnapshot(t *testing.T) {
	defaultSP := runtime.NewFake()
	overrideSP := runtime.NewFake()
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)
	p.RouteTo("dog", overrideSP)

	names := p.RoutedSessions()
	if len(names) != 2 || names[0] != "dog" || names[1] != "scribe" {
		t.Fatalf("RoutedSessions = %v, want [dog scribe]", names)
	}
}

type capProvider struct {
	*runtime.Fake
	caps runtime.ProviderCapabilities
}

func (p *capProvider) Capabilities() runtime.ProviderCapabilities { return p.caps }

func TestCapabilitiesIntersectsBackends(t *testing.T) {
	defaultSP := &capProvider{
		Fake: runtime.NewFake(),
		caps: runtime.ProviderCapabilities{CanReportAttachment: true, CanReportActivity: true},
	}
	overrideSP := &capProvider{
		Fake: runtime.NewFake(),
		caps: runtime.ProviderCapabilities{CanReportAttachment: false, CanReportActivity: true},
	}
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)

	got := p.Capabilities()
	if got.CanReportAttachment {
		t.Fatal("CanReportAttachment should be intersection (false)")
	}
	if !got.CanReportActivity {
		t.Fatal("CanReportActivity should be true (both backends agree)")
	}
}

type deadCheckProvider struct {
	*runtime.Fake
	dead bool
	err  error
}

func (p *deadCheckProvider) IsDeadRuntimeSession(string) (bool, error) {
	return p.dead, p.err
}

func TestIsDeadRuntimeSessionConsultsAllBackends(t *testing.T) {
	defaultSP := runtime.NewFake()
	deadSP := &deadCheckProvider{Fake: runtime.NewFake(), dead: true}
	p := New(defaultSP)
	p.RouteTo("scribe", deadSP)

	// Route hits deadSP first.
	dead, err := p.IsDeadRuntimeSession("scribe")
	if err != nil {
		t.Fatalf("IsDeadRuntimeSession: %v", err)
	}
	if !dead {
		t.Fatal("IsDeadRuntimeSession should report dead from routed backend")
	}

	// Unknown session: default doesn't implement checker → false, then
	// fall-through to deadSP which still reports dead.
	dead, err = p.IsDeadRuntimeSession("unknown")
	if err != nil {
		t.Fatalf("IsDeadRuntimeSession unknown: %v", err)
	}
	if !dead {
		t.Fatal("IsDeadRuntimeSession should fall through to override backend")
	}
}

func TestStopPropagatesNonGoneErrors(t *testing.T) {
	defaultSP := runtime.NewFake()
	wantErr := errors.New("backend down")
	overrideSP := &errStopProvider{Fake: runtime.NewFake(), stopErr: wantErr}
	p := New(defaultSP)
	p.RouteTo("scribe", overrideSP)

	err := p.Stop("scribe")
	if !errors.Is(err, wantErr) {
		t.Fatalf("Stop should propagate non-gone error, got %v", err)
	}
	if p.RoutedBackend("scribe") == nil {
		t.Fatal("Stop should not clear route on error")
	}
}

type errStopProvider struct {
	*runtime.Fake
	stopErr error
}

func (p *errStopProvider) Stop(string) error { return p.stopErr }
