// Package sessionmux provides a composite [runtime.Provider] that routes
// session operations to one of N backends based on per-session
// registration. Each session is mapped to an underlying provider via
// [Provider.RouteTo] before [Provider.Start] is called; sessions with no
// route fall back to the registered default backend.
//
// Use this when a city wants some named sessions to run on a different
// runtime backend than the city-level default — for example, one agent
// on Nomad while the rest stay on tmux. See [config.NamedSession.Session]
// for the per-session override config.
package sessionmux

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/gastownhall/gascity/internal/runtime"
)

// Provider routes session operations to one of several backends based on
// per-session registration. Sessions with no explicit route fall back to
// the default backend.
type Provider struct {
	defaultSP runtime.Provider

	mu     sync.RWMutex
	routes map[string]runtime.Provider
	// backends preserves a deterministic ordering of unique backends so
	// fan-out operations (ListRunning) visit them in a stable order. The
	// default backend is always at index 0.
	backends []runtime.Provider
}

var (
	_ runtime.Provider                      = (*Provider)(nil)
	_ runtime.DeadRuntimeSessionChecker     = (*Provider)(nil)
	_ runtime.InteractionProvider           = (*Provider)(nil)
	_ runtime.InterruptBoundaryWaitProvider = (*Provider)(nil)
	_ runtime.InterruptedTurnResetProvider  = (*Provider)(nil)
)

// New creates a multiplexing provider with the given default backend.
// Sessions registered via [Provider.RouteTo] dispatch to their bound
// backend; all other sessions go to defaultSP.
func New(defaultSP runtime.Provider) *Provider {
	return &Provider{
		defaultSP: defaultSP,
		routes:    make(map[string]runtime.Provider),
		backends:  []runtime.Provider{defaultSP},
	}
}

// DefaultBackend returns the provider used when no per-session route
// matches. Useful for callers that need to swap or interrogate the
// default after construction.
func (p *Provider) DefaultBackend() runtime.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.defaultSP
}

// RouteTo registers a session name to dispatch to the given backend.
// Must be called before Start for that session. Passing a nil backend
// clears any existing route for the name.
func (p *Provider) RouteTo(name string, sp runtime.Provider) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if sp == nil {
		delete(p.routes, name)
		return
	}
	p.routes[name] = sp
	p.registerBackendLocked(sp)
}

// Unroute removes a session's routing entry. Called on Stop to avoid
// leaking entries for destroyed sessions.
func (p *Provider) Unroute(name string) {
	p.mu.Lock()
	delete(p.routes, name)
	p.mu.Unlock()
}

// RoutedBackend returns the backend currently bound to the named
// session, or nil if the session uses the default. Exposed for tests
// and operator tools that need to introspect routing.
func (p *Provider) RoutedBackend(name string) runtime.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.routes[name]
}

// RoutedSessions returns a deterministic snapshot of session names with
// explicit (non-default) routes. Order is by session name.
func (p *Provider) RoutedSessions() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]string, 0, len(p.routes))
	for name := range p.routes {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// registerBackendLocked appends a new backend to the deterministic
// fan-out list if not already present. Caller holds p.mu write lock.
func (p *Provider) registerBackendLocked(sp runtime.Provider) {
	for _, existing := range p.backends {
		if existing == sp {
			return
		}
	}
	p.backends = append(p.backends, sp)
}

// route returns the provider that should handle the named session.
func (p *Provider) route(name string) runtime.Provider {
	p.mu.RLock()
	sp, ok := p.routes[name]
	p.mu.RUnlock()
	if ok {
		return sp
	}
	return p.defaultSP
}

// snapshotBackends returns the current backend list under read lock.
func (p *Provider) snapshotBackends() []runtime.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]runtime.Provider, len(p.backends))
	copy(out, p.backends)
	return out
}

// Start delegates to the routed backend.
func (p *Provider) Start(ctx context.Context, name string, cfg runtime.Config) error {
	return p.route(name).Start(ctx, name, cfg)
}

// Stop delegates to the routed backend and clears the route on success.
// If the routed backend reports the session unknown, falls through to
// the other registered backends to handle stale route entries left
// behind by controller restarts.
func (p *Provider) Stop(name string) error {
	primary := p.route(name)
	err := primary.Stop(name)
	if err == nil {
		p.Unroute(name)
		return nil
	}
	if !runtime.IsSessionGone(err) {
		return err
	}
	for _, backend := range p.snapshotBackends() {
		if backend == primary {
			continue
		}
		if backend.IsRunning(name) {
			if stopErr := backend.Stop(name); stopErr == nil {
				p.Unroute(name)
				return nil
			}
		}
	}
	return err
}

// Interrupt delegates to the routed backend.
func (p *Provider) Interrupt(name string) error {
	return p.route(name).Interrupt(name)
}

// IsRunning consults the routed backend first, then falls through to
// other backends to absorb stale route inconsistency.
func (p *Provider) IsRunning(name string) bool {
	if p.route(name).IsRunning(name) {
		return true
	}
	for _, backend := range p.snapshotBackends() {
		if backend.IsRunning(name) {
			return true
		}
	}
	return false
}

// IsDeadRuntimeSession returns true if any backend reports a dead
// runtime artifact for the name. Mirrors ListRunning's merged view so
// reapers can clean up sessions that left state behind on any backend.
func (p *Provider) IsDeadRuntimeSession(name string) (bool, error) {
	primary := p.route(name)
	if dead, err := providerDeadRuntimeSession(primary, name); dead || err != nil {
		return dead, err
	}
	for _, backend := range p.snapshotBackends() {
		if backend == primary {
			continue
		}
		if dead, err := providerDeadRuntimeSession(backend, name); dead || err != nil {
			return dead, err
		}
	}
	return false, nil
}

func providerDeadRuntimeSession(sp runtime.Provider, name string) (bool, error) {
	checker, ok := sp.(runtime.DeadRuntimeSessionChecker)
	if !ok {
		return false, nil
	}
	return checker.IsDeadRuntimeSession(name)
}

// IsAttached delegates to the routed backend.
func (p *Provider) IsAttached(name string) bool {
	return p.route(name).IsAttached(name)
}

// Attach delegates to the routed backend.
func (p *Provider) Attach(name string) error {
	return p.route(name).Attach(name)
}

// ProcessAlive delegates to the routed backend.
func (p *Provider) ProcessAlive(name string, processNames []string) bool {
	return p.route(name).ProcessAlive(name, processNames)
}

// Nudge delegates to the routed backend.
func (p *Provider) Nudge(name string, content []runtime.ContentBlock) error {
	return p.route(name).Nudge(name, content)
}

// WaitForIdle delegates to the routed backend when it supports explicit
// idle-boundary waiting.
func (p *Provider) WaitForIdle(ctx context.Context, name string, timeout time.Duration) error {
	if wp, ok := p.route(name).(runtime.IdleWaitProvider); ok {
		return wp.WaitForIdle(ctx, name, timeout)
	}
	return runtime.ErrInteractionUnsupported
}

// NudgeNow delegates to the routed backend when it supports immediate
// nudge delivery without an internal idle wait.
func (p *Provider) NudgeNow(name string, content []runtime.ContentBlock) error {
	if np, ok := p.route(name).(runtime.ImmediateNudgeProvider); ok {
		return np.NudgeNow(name, content)
	}
	return p.route(name).Nudge(name, content)
}

// ResetInterruptedTurn delegates to the routed backend when it supports
// provider-native interrupted-turn discard semantics.
func (p *Provider) ResetInterruptedTurn(ctx context.Context, name string) error {
	if rp, ok := p.route(name).(runtime.InterruptedTurnResetProvider); ok {
		return rp.ResetInterruptedTurn(ctx, name)
	}
	return runtime.ErrInteractionUnsupported
}

// WaitForInterruptBoundary delegates to the routed backend when it can
// confirm a provider-native interrupt boundary before the next turn
// injects.
func (p *Provider) WaitForInterruptBoundary(ctx context.Context, name string, since time.Time, timeout time.Duration) error {
	if wp, ok := p.route(name).(runtime.InterruptBoundaryWaitProvider); ok {
		return wp.WaitForInterruptBoundary(ctx, name, since, timeout)
	}
	return runtime.ErrInteractionUnsupported
}

// Pending delegates to the routed backend when it supports structured
// interactions.
func (p *Provider) Pending(name string) (*runtime.PendingInteraction, error) {
	if ip, ok := p.route(name).(runtime.InteractionProvider); ok {
		return ip.Pending(name)
	}
	return nil, runtime.ErrInteractionUnsupported
}

// Respond delegates to the routed backend when it supports structured
// interactions.
func (p *Provider) Respond(name string, response runtime.InteractionResponse) error {
	if ip, ok := p.route(name).(runtime.InteractionProvider); ok {
		return ip.Respond(name, response)
	}
	return runtime.ErrInteractionUnsupported
}

// SetMeta delegates to the routed backend.
func (p *Provider) SetMeta(name, key, value string) error {
	return p.route(name).SetMeta(name, key, value)
}

// GetMeta delegates to the routed backend.
func (p *Provider) GetMeta(name, key string) (string, error) {
	return p.route(name).GetMeta(name, key)
}

// RemoveMeta delegates to the routed backend.
func (p *Provider) RemoveMeta(name, key string) error {
	return p.route(name).RemoveMeta(name, key)
}

// Peek delegates to the routed backend.
func (p *Provider) Peek(name string, lines int) (string, error) {
	return p.route(name).Peek(name, lines)
}

// ListRunning queries every registered backend and merges results in a
// deterministic order. A partial failure surfaces as a merged error so
// callers can distinguish "no sessions" from "some backends failed".
func (p *Provider) ListRunning(prefix string) ([]string, error) {
	backends := p.snapshotBackends()
	results := make([]runtime.BackendListResult, 0, len(backends))
	for i, backend := range backends {
		label := "default"
		if i > 0 {
			label = backendLabel(i)
		}
		names, err := backend.ListRunning(prefix)
		results = append(results, runtime.BackendListResult{
			Label: label,
			Names: names,
			Err:   err,
		})
	}
	return runtime.MergeBackendListResults(results...)
}

func backendLabel(i int) string {
	switch i {
	case 1:
		return "override-1"
	case 2:
		return "override-2"
	case 3:
		return "override-3"
	}
	return "override"
}

// GetLastActivity delegates to the routed backend.
func (p *Provider) GetLastActivity(name string) (time.Time, error) {
	return p.route(name).GetLastActivity(name)
}

// ClearScrollback delegates to the routed backend.
func (p *Provider) ClearScrollback(name string) error {
	return p.route(name).ClearScrollback(name)
}

// CopyTo delegates to the routed backend.
func (p *Provider) CopyTo(name, src, relDst string) error {
	return p.route(name).CopyTo(name, src, relDst)
}

// SendKeys delegates to the routed backend.
func (p *Provider) SendKeys(name string, keys ...string) error {
	return p.route(name).SendKeys(name, keys...)
}

// RunLive delegates to the routed backend.
func (p *Provider) RunLive(name string, cfg runtime.Config) error {
	return p.route(name).RunLive(name, cfg)
}

// Capabilities returns the intersection of capabilities across all
// registered backends. A capability holds only if every backend reports
// it; otherwise some sessions would not honor the implied contract.
func (p *Provider) Capabilities() runtime.ProviderCapabilities {
	caps := runtime.ProviderCapabilities{
		CanReportAttachment: true,
		CanReportActivity:   true,
	}
	for _, backend := range p.snapshotBackends() {
		bc := backend.Capabilities()
		caps.CanReportAttachment = caps.CanReportAttachment && bc.CanReportAttachment
		caps.CanReportActivity = caps.CanReportActivity && bc.CanReportActivity
	}
	return caps
}

// SleepCapability reports idle sleep capability for the routed backend.
func (p *Provider) SleepCapability(name string) runtime.SessionSleepCapability {
	if scp, ok := p.route(name).(runtime.SleepCapabilityProvider); ok {
		return scp.SleepCapability(name)
	}
	return runtime.SessionSleepCapabilityDisabled
}
