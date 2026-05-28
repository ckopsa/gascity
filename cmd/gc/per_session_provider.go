package main

import (
	"os"
	"sort"
	"strings"

	"github.com/gastownhall/gascity/internal/config"
)

// namedSessionForAgent returns the named-session entry whose template
// matches the agent's qualified identity, or nil when no named session
// adopts this agent. Pool/named hybrids may produce multiple named
// sessions pointing at the same template — the first match wins, which
// matches the policy used elsewhere (gc cmd_session.go:637 / cmd_start
// "always" mode lookup).
func namedSessionForAgent(cfg *config.City, agent *config.Agent) *config.NamedSession {
	if cfg == nil || agent == nil {
		return nil
	}
	agentQualified := agent.QualifiedName()
	for i := range cfg.NamedSessions {
		ns := &cfg.NamedSessions[i]
		if ns.TemplateQualifiedName() == agentQualified {
			return ns
		}
	}
	return nil
}

// effectiveProviderForAgent returns the effective session-provider name
// for the given agent. Precedence: GC_SESSION env > named_session
// override > city default. Mirrors [config.NamedSession.EffectiveProvider]
// for agents that don't have a matching named session.
func effectiveProviderForAgent(cfg *config.City, agent *config.Agent) string {
	if v := strings.TrimSpace(os.Getenv("GC_SESSION")); v != "" {
		return v
	}
	if cfg == nil {
		return ""
	}
	if ns := namedSessionForAgent(cfg, agent); ns != nil {
		if v := strings.TrimSpace(ns.Session.Provider); v != "" {
			return v
		}
	}
	return strings.TrimSpace(cfg.Session.Provider)
}

// diffOverrideSessions returns the sorted set of session-runtime-names
// whose effective provider differs between the two maps. Used by the
// reload path to compute the minimum drain set: only the sessions whose
// backend actually flipped need to stop.
func diffOverrideSessions(oldMap, newMap map[string]string) []string {
	if len(oldMap) == 0 && len(newMap) == 0 {
		return nil
	}
	out := map[string]bool{}
	for name, oldP := range oldMap {
		if newP, ok := newMap[name]; !ok || newP != oldP {
			out[name] = true
		}
	}
	for name, newP := range newMap {
		if oldP, ok := oldMap[name]; !ok || oldP != newP {
			out[name] = true
		}
	}
	if len(out) == 0 {
		return nil
	}
	names := make([]string, 0, len(out))
	for name := range out {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// dedupStringSlice returns the input with duplicates removed, preserving
// first occurrence order. Used by the reload drain set when city-default
// and per-session changes can both elect the same session.
func dedupStringSlice(in []string) []string {
	if len(in) <= 1 {
		return in
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

// effectiveNamedSessionProviders returns a map of session-runtime-name →
// effective provider name for every NamedSession whose override differs
// from the city default. Used by the hot-reload path to detect when the
// override topology has changed.
func effectiveNamedSessionProviders(cfg *config.City, cityName, cityProviderName string, envLookup func(string) string) map[string]string {
	if cfg == nil {
		return nil
	}
	if envLookup == nil {
		envLookup = os.Getenv
	}
	out := map[string]string{}
	for i := range cfg.NamedSessions {
		ns := &cfg.NamedSessions[i]
		effective := ns.EffectiveProvider(cfg, envLookup)
		if effective == "" || effective == cityProviderName {
			continue
		}
		runtimeName := config.NamedSessionRuntimeName(cityName, cfg.Workspace, ns.QualifiedName())
		out[runtimeName] = effective
	}
	return out
}
