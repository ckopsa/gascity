//go:build integration

package nomad

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/runtime/runtimetest"
)

// TestNomadConformance runs the [runtime.Provider] conformance suite against
// a real Nomad cluster. It exists in parity with the K8s session conformance
// test in test/integration/session_k8s_test.go and covers the same eight
// surfaces called out in le-nno1.7: session lifecycle, exec/nudge, meta
// storage, file staging (CopyTo), scrollback capture, attach detection,
// process liveness, and graceful shutdown.
//
// Required env vars:
//
//	NOMAD_ADDR     — Nomad HTTP API endpoint (e.g. http://nomad:4646).
//	GC_NOMAD_IMAGE — container image with tmux + python3 + bash + base64
//	                 pre-installed. The conformance suite runs in prebaked
//	                 mode, so no staging task is scheduled; the image must
//	                 already provide everything Start needs to drop tmux.
//
// Optional env vars:
//
//	NOMAD_TOKEN          — passed through by api.DefaultConfig if set.
//	NOMAD_NAMESPACE      — passed through by api.DefaultConfig if set.
//	NOMAD_REGION         — passed through by api.DefaultConfig if set.
//	GC_NOMAD_DATACENTERS — comma-separated datacenter list (default: "*").
//
// Example:
//
//	NOMAD_ADDR=http://192.168.86.40:4646 \
//	NOMAD_TOKEN=$(pass-cli item show nomad-readwrite --field value) \
//	GC_NOMAD_IMAGE=docker.kopsa.info/gc-agent:latest \
//	GC_NOMAD_DATACENTERS=home \
//	go test -tags integration ./internal/runtime/nomad/ -run TestNomadConformance -v -timeout 15m
//
// The suite splits into the lifecycle group (each subtest registers a fresh
// job — slow, ~30s per case) and the shared-session group (one alloc serves
// every metadata/observation/signaling subtest). Reusing the alloc keeps the
// metadata + signaling surface area cheap; alloc placement is the dominant
// cost on a real cluster.
func TestNomadConformance(t *testing.T) {
	if os.Getenv("NOMAD_ADDR") == "" {
		t.Skip("NOMAD_ADDR not set")
	}
	image := strings.TrimSpace(os.Getenv("GC_NOMAD_IMAGE"))
	if image == "" {
		t.Skip("GC_NOMAD_IMAGE not set")
	}

	ops, err := newRealNomadOps("", "")
	if err != nil {
		t.Fatalf("newRealNomadOps: %v", err)
	}
	p := newProviderWithOps(ops)
	p.image = image
	// prebaked=true skips workspace EmptyDir staging, city init, and beads
	// init. The conformance suite exercises the Provider interface, not the
	// staging/beads side-channels — those have unit coverage in le-nno1.4 /
	// .5 and end-to-end coverage in the per-rig deploys.
	p.prebaked = true
	p.stderr = io.Discard
	if dc := strings.TrimSpace(os.Getenv("GC_NOMAD_DATACENTERS")); dc != "" {
		p.datacenters = strings.Split(dc, ",")
	}
	if ns := strings.TrimSpace(os.Getenv("NOMAD_NAMESPACE")); ns != "" {
		p.namespace = ns
	}
	if np := strings.TrimSpace(os.Getenv("GC_NOMAD_NODEPOOL")); np != "" {
		p.nodePool = np
	}

	var counter int64
	newSession := func(t *testing.T) (runtime.Provider, runtime.Config, string) {
		id := atomic.AddInt64(&counter, 1)
		// Job IDs derived from name go through SanitizeJobID; keep names
		// short + lowercase + dash-friendly so the resulting job ID is
		// human-readable in the Nomad UI when a test leaves debris.
		name := fmt.Sprintf("gc-nomad-conform-%d", id)
		t.Cleanup(func() { _ = p.Stop(name) })
		return p, runtime.Config{
			Command: "sleep 300",
			WorkDir: "/workspace",
		}, name
	}

	runtimetest.RunLifecycleTests(t, newSession)

	t.Run("SharedSession", func(t *testing.T) {
		name := "gc-nomad-conform-shared"
		cfg := runtime.Config{Command: "sleep 300", WorkDir: "/workspace"}
		if err := p.Start(context.Background(), name, cfg); err != nil {
			t.Fatalf("Start shared session: %v", err)
		}
		t.Cleanup(func() { _ = p.Stop(name) })
		runtimetest.RunSessionTests(t, p, cfg, name)
	})
}
