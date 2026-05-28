package nomad

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/hashicorp/nomad/api"
)

// fakeNomadOps is an in-memory nomadOps for tests. It records every call so
// assertions can inspect call ordering and arguments, and exposes hooks for
// configuring return values per method or per ID. Mirror of fakeK8sOps in
// internal/runtime/k8s/exec.go.
//
// All methods are safe for concurrent use; the controller exercises the
// provider from multiple goroutines and tests inherit that contract.
type fakeNomadOps struct {
	mu sync.Mutex

	// In-memory state.
	jobs   map[string]*api.Job        // jobID -> spec
	allocs map[string]*api.Allocation // allocID -> alloc
	nodes  map[string]*api.Node       // nodeID -> node

	// Recorded calls for assertion. Each entry is a fakeNomadCall in
	// invocation order.
	calls []fakeNomadCall

	// Configurable behaviors. Set these from tests before exercising the
	// provider. nil means "default" (success with empty/zero result).
	registerErr  error
	stopJobErr   error
	listErr      error
	getAllocErr  error
	stopAllocErr error
	getNodeErr   error
	listJobsErr  error

	// execFunc handles execInAlloc. When nil, the fake returns exit 0 with
	// no output. Implementations may read stdin and write to stdout/stderr.
	execFunc func(allocID, task string, cmd []string, stdin io.Reader, stdout, stderr io.Writer) (int, error)

	// logsFunc handles streamAllocLogs. When nil, the fake returns an
	// already-closed frames channel and an empty error channel.
	logsFunc func(allocID, task, logType, origin string, offset int64, follow bool, cancel chan struct{}) (<-chan *api.StreamFrame, <-chan error)

	// getAllocFunc, when non-nil, fully replaces getAlloc's default map
	// lookup. Tests use this to drive blocking-query scenarios: scripted
	// sequences of allocs, advancing LastIndex on state changes, simulated
	// timeouts (same index returned twice), and on-demand errors. The hook
	// runs outside the fake's mutex so it can sleep without blocking other
	// fake methods.
	getAllocFunc func(allocID string, q *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error)
}

// fakeNomadCall records a single nomadOps invocation. Tests inspect the
// .method field to assert call order and the typed fields for arguments.
type fakeNomadCall struct {
	method  string
	jobID   string
	allocID string
	nodeID  string
	task    string
	cmd     []string
	filter  string
	purge   bool
	follow  bool
	logType string
	origin  string
	offset  int64
	tty     bool
	jobSpec *api.Job
}

func newFakeNomadOps() *fakeNomadOps {
	return &fakeNomadOps{
		jobs:   make(map[string]*api.Job),
		allocs: make(map[string]*api.Allocation),
		nodes:  make(map[string]*api.Node),
	}
}

func (f *fakeNomadOps) record(call fakeNomadCall) {
	f.calls = append(f.calls, call)
}

func (f *fakeNomadOps) registerJob(_ context.Context, job *api.Job) (*api.JobRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := ""
	if job != nil && job.ID != nil {
		id = *job.ID
	}
	f.record(fakeNomadCall{method: "registerJob", jobID: id, jobSpec: job})
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	if job != nil && job.ID != nil {
		f.jobs[*job.ID] = job
	}
	evalID := "eval-" + id
	return &api.JobRegisterResponse{EvalID: evalID}, nil
}

func (f *fakeNomadOps) stopJob(_ context.Context, jobID string, purge bool) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fakeNomadCall{method: "stopJob", jobID: jobID, purge: purge})
	if f.stopJobErr != nil {
		return "", f.stopJobErr
	}
	if _, ok := f.jobs[jobID]; !ok {
		return "", fmt.Errorf("%w: job %q", ErrNomadNotFound, jobID)
	}
	if purge {
		delete(f.jobs, jobID)
	}
	return "eval-stop-" + jobID, nil
}

func (f *fakeNomadOps) listAllocs(_ context.Context, filter string, _ *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fakeNomadCall{method: "listAllocs", filter: filter})
	if f.listErr != nil {
		return nil, nil, f.listErr
	}
	var stubs []*api.AllocationListStub
	for _, a := range f.allocs {
		if !matchesFakeFilter(a, filter) {
			continue
		}
		stubs = append(stubs, a.Stub())
	}
	return stubs, &api.QueryMeta{LastIndex: uint64(len(stubs))}, nil
}

func (f *fakeNomadOps) getAlloc(_ context.Context, allocID string, q *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
	f.mu.Lock()
	f.record(fakeNomadCall{method: "getAlloc", allocID: allocID})
	fn := f.getAllocFunc
	staticErr := f.getAllocErr
	a, ok := f.allocs[allocID]
	f.mu.Unlock()
	if fn != nil {
		// Run outside the lock so scripted blocking-query hooks can sleep
		// or wait on channels without deadlocking concurrent fake calls.
		return fn(allocID, q)
	}
	if staticErr != nil {
		return nil, nil, staticErr
	}
	if !ok {
		return nil, nil, fmt.Errorf("%w: alloc %q", ErrNomadNotFound, allocID)
	}
	return a, &api.QueryMeta{LastIndex: 1}, nil
}

func (f *fakeNomadOps) stopAlloc(_ context.Context, alloc *api.Allocation) (*api.AllocStopResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := ""
	if alloc != nil {
		id = alloc.ID
	}
	f.record(fakeNomadCall{method: "stopAlloc", allocID: id})
	if f.stopAllocErr != nil {
		return nil, f.stopAllocErr
	}
	if _, ok := f.allocs[id]; !ok {
		return nil, fmt.Errorf("%w: alloc %q", ErrNomadNotFound, id)
	}
	return &api.AllocStopResponse{EvalID: "eval-stop-" + id}, nil
}

func (f *fakeNomadOps) execInAlloc(_ context.Context, alloc *api.Allocation, task string, cmd []string, tty bool, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	f.mu.Lock()
	id := ""
	if alloc != nil {
		id = alloc.ID
	}
	f.record(fakeNomadCall{method: "execInAlloc", allocID: id, task: task, cmd: cmd, tty: tty})
	fn := f.execFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(id, task, cmd, stdin, stdout, stderr)
	}
	return 0, nil
}

func (f *fakeNomadOps) streamAllocLogs(_ context.Context, alloc *api.Allocation, task, logType, origin string, offset int64, follow bool, cancel chan struct{}) (<-chan *api.StreamFrame, <-chan error) {
	f.mu.Lock()
	id := ""
	if alloc != nil {
		id = alloc.ID
	}
	f.record(fakeNomadCall{
		method:  "streamAllocLogs",
		allocID: id,
		task:    task,
		logType: logType,
		origin:  origin,
		offset:  offset,
		follow:  follow,
	})
	fn := f.logsFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(id, task, logType, origin, offset, follow, cancel)
	}
	frames := make(chan *api.StreamFrame)
	errs := make(chan error, 1)
	close(frames)
	return frames, errs
}

func (f *fakeNomadOps) getNode(_ context.Context, nodeID string) (*api.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fakeNomadCall{method: "getNode", nodeID: nodeID})
	if f.getNodeErr != nil {
		return nil, f.getNodeErr
	}
	n, ok := f.nodes[nodeID]
	if !ok {
		return nil, fmt.Errorf("%w: node %q", ErrNomadNotFound, nodeID)
	}
	return n, nil
}

func (f *fakeNomadOps) listJobs(_ context.Context, q *api.QueryOptions) ([]*api.JobListStub, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fakeNomadCall{method: "listJobs"})
	if f.listJobsErr != nil {
		return nil, nil, f.listJobsErr
	}
	prefix := ""
	if q != nil {
		prefix = q.Prefix
	}
	var stubs []*api.JobListStub
	for id, j := range f.jobs {
		if j == nil {
			continue
		}
		if prefix != "" && !strings.HasPrefix(id, prefix) {
			continue
		}
		stub := jobToStub(j, f.allocs)
		stubs = append(stubs, stub)
	}
	return stubs, &api.QueryMeta{LastIndex: uint64(len(stubs))}, nil
}

// jobToStub derives a JobListStub from an api.Job + the fake's alloc map.
// Mirrors the production server response shape closely enough that
// ListRunning's filtering logic works against the fake.
func jobToStub(j *api.Job, allocs map[string]*api.Allocation) *api.JobListStub {
	stub := &api.JobListStub{
		Name: derefString(j.Name),
		Meta: copyMeta(j.Meta),
	}
	if j.ID != nil {
		stub.ID = *j.ID
	}
	if j.Namespace != nil {
		stub.Namespace = *j.Namespace
	}
	if j.Type != nil {
		stub.Type = *j.Type
	}
	// Build a JobSummary from the alloc map so jobHasRunningAgentAlloc
	// returns true when a fake alloc is in state "running" under the
	// canonical task group name.
	summary := &api.JobSummary{
		JobID:   stub.ID,
		Summary: map[string]api.TaskGroupSummary{},
	}
	if j.ID != nil {
		for _, a := range allocs {
			if a == nil || a.JobID != *j.ID {
				continue
			}
			tg := summary.Summary[a.TaskGroup]
			switch a.ClientStatus {
			case api.AllocClientStatusRunning:
				tg.Running++
			case api.AllocClientStatusComplete:
				tg.Complete++
			case api.AllocClientStatusFailed:
				tg.Failed++
			case api.AllocClientStatusLost:
				tg.Lost++
			case api.AllocClientStatusPending:
				tg.Starting++
			}
			summary.Summary[a.TaskGroup] = tg
		}
	}
	stub.JobSummary = summary
	return stub
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func copyMeta(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// matchesFakeFilter implements a tiny subset of go-bexpr for tests: only
// `<field> == "<value>"` against known stub fields. Unknown filters match
// everything so tests don't have to set filter strings unless they care.
func matchesFakeFilter(a *api.Allocation, filter string) bool {
	if filter == "" {
		return true
	}
	parts := strings.SplitN(filter, "==", 2)
	if len(parts) != 2 {
		return true
	}
	field := strings.TrimSpace(parts[0])
	value := strings.Trim(strings.TrimSpace(parts[1]), `"`)
	switch field {
	case "JobID":
		return a.JobID == value
	case "TaskGroup":
		return a.TaskGroup == value
	case "ClientStatus":
		return a.ClientStatus == value
	}
	return true
}

// methodCalls returns the recorded method names in order. Convenience for
// tests asserting call sequences.
func (f *fakeNomadOps) methodCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.calls))
	for i, c := range f.calls {
		out[i] = c.method
	}
	return out
}
