// Package nomad implements the Gas City runtime.Provider on top of a
// HashiCorp Nomad cluster. Sessions are mapped to Nomad allocations: a
// per-session job spec runs a single tmux-bearing task that gc drives via
// the Nomad exec endpoint.
//
// This file defines the nomadOps interface — a thin abstraction over the
// Nomad HTTP API used by the rest of the provider. Mirror of
// internal/runtime/k8s/k8sOps: provider logic depends on this interface,
// tests substitute a fake implementation, and the real implementation
// (realNomadOps) wraps the github.com/hashicorp/nomad/api client.
package nomad

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/hashicorp/nomad/api"
)

// Sentinel errors returned by nomadOps. Callers use errors.Is to classify
// failures and decide whether to retry. The underlying api error is wrapped
// so errors.As can also extract api.UnexpectedResponseError for inspection.
var (
	// ErrNomadNotFound indicates the requested resource does not exist
	// (HTTP 404). Idempotent operations (stopJob, stopAlloc) treat this as
	// success and return nil to the caller; this error is exposed for
	// callers that need to distinguish "absent" from "present" explicitly.
	ErrNomadNotFound = errors.New("nomad: not found")

	// ErrNomadTransient indicates a retriable failure: 5xx response, network
	// error, or read timeout. Callers may retry with backoff.
	ErrNomadTransient = errors.New("nomad: transient")

	// ErrNomadFatal indicates a non-retriable failure: 4xx response other
	// than 404 (validation error, ACL denial, malformed request).
	ErrNomadFatal = errors.New("nomad: fatal")
)

// nomadOps abstracts the Nomad HTTP API calls used by the provider. The
// interface mirrors internal/runtime/k8s/k8sOps so the same test pattern
// applies: provider logic depends on the interface, the real implementation
// wraps the api.Client, and tests pass a fakeNomadOps to drive the provider
// without a Nomad cluster.
type nomadOps interface {
	// registerJob submits a job spec. Nomad treats a Register call as
	// create-or-update based on the spec's ID. Returns the evaluation ID
	// for the resulting scheduling event.
	registerJob(ctx context.Context, job *api.Job) (*api.JobRegisterResponse, error)

	// stopJob deregisters a job by ID. If purge is true the job is removed
	// entirely; otherwise it remains in the system in stopped state so
	// historical queries succeed. Returns the eval ID for the stop event.
	// Returns ErrNomadNotFound if the job does not exist.
	stopJob(ctx context.Context, jobID string, purge bool) (string, error)

	// listAllocs returns allocation stubs. The filter argument is a
	// go-bexpr expression evaluated server-side (for example,
	// `JobID == "gc-session-foo"` or `TaskGroup == "agent"`). Pass q to
	// supply WaitIndex/WaitTime for blocking queries.
	listAllocs(ctx context.Context, filter string, q *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error)

	// getAlloc retrieves a full allocation by ID. q may carry WaitIndex
	// for blocking queries — callers polling for state changes use the
	// QueryMeta.LastIndex from a previous response as the next WaitIndex.
	// Returns ErrNomadNotFound if the alloc does not exist.
	getAlloc(ctx context.Context, allocID string, q *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error)

	// stopAlloc stops a single allocation. Nomad will reschedule unless the
	// allocation's job is also stopped. Returns ErrNomadNotFound if the
	// alloc does not exist.
	stopAlloc(ctx context.Context, alloc *api.Allocation) (*api.AllocStopResponse, error)

	// execInAlloc runs cmd inside an allocation's named task and streams
	// stdin/stdout/stderr over the Nomad exec endpoint. Blocks until the
	// command exits and returns its exit code. tty controls whether the
	// session is allocated a PTY (rarely needed for gc's tmux flows).
	execInAlloc(ctx context.Context, alloc *api.Allocation, task string, cmd []string, tty bool, stdin io.Reader, stdout, stderr io.Writer) (int, error)

	// streamAllocLogs streams stdout or stderr from a task. logType must be
	// "stdout" or "stderr"; origin must be "start" or "end". If follow is
	// true, the stream stays open until the caller closes cancel. The
	// caller MUST close cancel to release the underlying goroutine.
	streamAllocLogs(ctx context.Context, alloc *api.Allocation, task, logType, origin string, offset int64, follow bool, cancel chan struct{}) (<-chan *api.StreamFrame, <-chan error)

	// getNode retrieves node detail by node ID. Returns ErrNomadNotFound
	// if the node does not exist.
	getNode(ctx context.Context, nodeID string) (*api.Node, error)

	// listJobs returns job stubs visible to the configured namespace, with
	// Meta included in each stub so callers can filter on Job.Meta without
	// per-job lookups. Pass q to supply Prefix/WaitIndex if needed. Used by
	// Provider.ListRunning for orphan detection.
	listJobs(ctx context.Context, q *api.QueryOptions) ([]*api.JobListStub, *api.QueryMeta, error)
}

// realNomadOps is the production nomadOps implementation. It wraps an
// api.Client configured from NOMAD_ADDR + NOMAD_TOKEN (and the rest of the
// standard Nomad env vars — see api.DefaultConfig). All methods normalize
// errors through classifyError so callers can use errors.Is(err, ErrNomad*).
type realNomadOps struct {
	client *api.Client
}

// resolveNomadConn determines the Nomad endpoint and ACL token from the
// environment and the explicit config values (sourced from NomadConfig).
// Env vars take precedence over config so operators can override per-machine
// without editing city.toml. NOMAD_ADDR is required in practice: when neither
// the env var nor the config address is set, this returns an error rather
// than letting api.DefaultConfig silently fall back to http://127.0.0.1:4646.
// The token is optional and may be empty.
func resolveNomadConn(address, token string) (addr, tok string, err error) {
	addr = strings.TrimSpace(os.Getenv("NOMAD_ADDR"))
	if addr == "" {
		addr = strings.TrimSpace(address)
	}
	if addr == "" {
		return "", "", fmt.Errorf("nomad: NOMAD_ADDR is required")
	}
	tok = strings.TrimSpace(os.Getenv("NOMAD_TOKEN"))
	if tok == "" {
		tok = strings.TrimSpace(token)
	}
	return addr, tok, nil
}

// newRealNomadOps builds a realNomadOps using api.DefaultConfig, which reads
// NOMAD_NAMESPACE, NOMAD_REGION, and the TLS env vars from the environment.
// The address and token arguments (from NomadConfig) are applied on top so
// city.toml can configure the provider without exporting NOMAD_ADDR /
// NOMAD_TOKEN into the gc client's env; env still wins — see resolveNomadConn.
func newRealNomadOps(address, token string) (*realNomadOps, error) {
	addr, tok, err := resolveNomadConn(address, token)
	if err != nil {
		return nil, err
	}
	cfg := api.DefaultConfig()
	// Override DefaultConfig's NOMAD_ADDR read so a config-supplied address
	// replaces the 127.0.0.1:4646 fallback. When NOMAD_ADDR is set, addr
	// already equals it, so this is a no-op and env still wins.
	cfg.Address = addr
	if tok != "" {
		cfg.SecretID = tok
	}
	client, err := api.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("nomad: creating client: %w", err)
	}
	return &realNomadOps{client: client}, nil
}

func (r *realNomadOps) registerJob(ctx context.Context, job *api.Job) (*api.JobRegisterResponse, error) {
	resp, _, err := r.client.Jobs().Register(job, writeOpts(ctx))
	if err != nil {
		return nil, classifyError(err)
	}
	return resp, nil
}

func (r *realNomadOps) stopJob(ctx context.Context, jobID string, purge bool) (string, error) {
	evalID, _, err := r.client.Jobs().Deregister(jobID, purge, writeOpts(ctx))
	if err != nil {
		return "", classifyError(err)
	}
	return evalID, nil
}

func (r *realNomadOps) listAllocs(ctx context.Context, filter string, q *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error) {
	q = withContext(ctx, q)
	if filter != "" {
		q.Filter = filter
	}
	stubs, meta, err := r.client.Allocations().List(q)
	if err != nil {
		return nil, meta, classifyError(err)
	}
	return stubs, meta, nil
}

func (r *realNomadOps) getAlloc(ctx context.Context, allocID string, q *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
	q = withContext(ctx, q)
	alloc, meta, err := r.client.Allocations().Info(allocID, q)
	if err != nil {
		return nil, meta, classifyError(err)
	}
	return alloc, meta, nil
}

func (r *realNomadOps) stopAlloc(ctx context.Context, alloc *api.Allocation) (*api.AllocStopResponse, error) {
	// Allocations.Stop takes QueryOptions despite being a write — Nomad's API
	// client mirrors the underlying PUT endpoint's signature.
	resp, err := r.client.Allocations().Stop(alloc, withContext(ctx, nil))
	if err != nil {
		return nil, classifyError(err)
	}
	return resp, nil
}

func (r *realNomadOps) execInAlloc(ctx context.Context, alloc *api.Allocation, task string, cmd []string, tty bool, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	// The streaming-framing concerns (terminal resize, partial reads, frame
	// multiplexing) are the responsibility of le-nno1.3 — this layer
	// exposes the api.Allocations.Exec primitive unchanged so that ticket
	// can wrap it without re-plumbing through the interface.
	//
	// Nomad's client unconditionally reads from stdin in a goroutine, so a
	// nil reader panics (allocations_exec.go startTransmit). Substitute an
	// empty reader when the caller has no stdin to send.
	if stdin == nil {
		stdin = strings.NewReader("")
	}
	exit, err := r.client.Allocations().Exec(ctx, alloc, task, tty, cmd, stdin, stdout, stderr, nil, nil)
	if err != nil {
		return exit, classifyError(err)
	}
	return exit, nil
}

func (r *realNomadOps) streamAllocLogs(ctx context.Context, alloc *api.Allocation, task, logType, origin string, offset int64, follow bool, cancel chan struct{}) (<-chan *api.StreamFrame, <-chan error) {
	q := (&api.QueryOptions{}).WithContext(ctx)
	return r.client.AllocFS().Logs(alloc, follow, task, logType, origin, offset, cancel, q)
}

func (r *realNomadOps) getNode(ctx context.Context, nodeID string) (*api.Node, error) {
	node, _, err := r.client.Nodes().Info(nodeID, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return nil, classifyError(err)
	}
	return node, nil
}

func (r *realNomadOps) listJobs(ctx context.Context, q *api.QueryOptions) ([]*api.JobListStub, *api.QueryMeta, error) {
	// Meta=true asks the server to include Job.Meta in each stub so
	// ListRunning can filter on the gc-session marker without a separate
	// getJob per stub.
	opts := &api.JobListOptions{Fields: &api.JobListFields{Meta: true}}
	stubs, meta, err := r.client.Jobs().ListOptions(opts, withContext(ctx, q))
	if err != nil {
		return nil, meta, classifyError(err)
	}
	return stubs, meta, nil
}

// classifyError maps a raw nomad/api error to one of the ErrNomad* sentinels
// so callers can use errors.Is to decide retry/abort. The original error is
// wrapped so callers that need richer detail can errors.As to api.UnexpectedResponseError.
func classifyError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Context errors pass through unchanged — they are not Nomad failures
		// and callers handle them with the usual ctx.Err() pattern.
		return err
	}
	var unexpected api.UnexpectedResponseError
	if errors.As(err, &unexpected) {
		switch unexpected.StatusCode() {
		case http.StatusNotFound:
			return fmt.Errorf("%w: %w", ErrNomadNotFound, err)
		case http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
			return fmt.Errorf("%w: %w", ErrNomadTransient, err)
		default:
			return fmt.Errorf("%w: %w", ErrNomadFatal, err)
		}
	}
	// Non-HTTP error (transport failure, JSON decode failure, etc.). Treat
	// as transient — the request never reached a definitive Nomad answer,
	// so a retry is reasonable.
	return fmt.Errorf("%w: %w", ErrNomadTransient, err)
}

// writeOpts returns a *api.WriteOptions bound to ctx, suitable for passing
// to any Jobs/Allocations write method.
func writeOpts(ctx context.Context) *api.WriteOptions {
	return (&api.WriteOptions{}).WithContext(ctx)
}

// withContext returns q with ctx attached, allocating a fresh QueryOptions
// if q is nil so callers don't have to nil-check on every call site.
func withContext(ctx context.Context, q *api.QueryOptions) *api.QueryOptions {
	if q == nil {
		q = &api.QueryOptions{}
	}
	return q.WithContext(ctx)
}
