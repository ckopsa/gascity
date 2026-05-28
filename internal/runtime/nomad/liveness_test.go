package nomad

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
)

// fastWatchOptions returns watchOptions tuned for tests: tiny intervals so a
// scripted sequence completes in milliseconds, no jitter so timing is
// deterministic.
func fastWatchOptions() watchOptions {
	return watchOptions{
		WaitTime:         50 * time.Millisecond,
		NotFoundInterval: 5 * time.Millisecond,
		InitialBackoff:   1 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		BackoffJitter:    0,
	}
}

// recvEventTimeout is the wait used by recvEvent — long enough to absorb
// scheduler/CI jitter while keeping the test suite snappy.
const recvEventTimeout = time.Second

// recvEvent waits up to recvEventTimeout for an event from ch. Fails the test
// if no event arrives in time or the channel closes unexpectedly.
func recvEvent(t *testing.T, ch <-chan allocEvent) allocEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("channel closed unexpectedly")
		}
		return ev
	case <-time.After(recvEventTimeout):
		t.Fatalf("timed out after %s waiting for event", recvEventTimeout)
	}
	panic("unreachable")
}

// expectClosed waits up to timeout for the channel to close. Fails the test
// if an event arrives or the channel stays open.
func expectClosed(t *testing.T, ch <-chan allocEvent, timeout time.Duration) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if ok {
			t.Fatalf("expected channel close; got event %+v", ev)
		}
	case <-time.After(timeout):
		t.Fatalf("channel did not close within %s", timeout)
	}
}

// TestWatchAlloc_EmitsInitialState confirms the first event always carries
// the current alloc snapshot without waiting for a state change.
func TestWatchAlloc_EmitsInitialState(t *testing.T) {
	f := newFakeNomadOps()
	want := &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		return want, &api.QueryMeta{LastIndex: 7}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	ev := recvEvent(t, ch)
	if !ev.Found {
		t.Errorf("Found = false, want true; ev = %+v", ev)
	}
	if ev.Alloc != want {
		t.Errorf("Alloc = %p, want %p", ev.Alloc, want)
	}
	if ev.Index != 7 {
		t.Errorf("Index = %d, want 7", ev.Index)
	}
	if ev.Err != nil {
		t.Errorf("Err = %v, want nil", ev.Err)
	}
}

// TestWatchAlloc_AdvancesWaitIndex confirms the watcher passes the previous
// LastIndex as WaitIndex on subsequent requests — the core blocking-query
// contract that makes long-poll efficient.
func TestWatchAlloc_AdvancesWaitIndex(t *testing.T) {
	f := newFakeNomadOps()
	var (
		mu          sync.Mutex
		seenIndexes []uint64
	)
	var call atomic.Int32

	f.getAllocFunc = func(_ string, q *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		n := call.Add(1)
		var wi uint64
		if q != nil {
			wi = q.WaitIndex
		}
		mu.Lock()
		seenIndexes = append(seenIndexes, wi)
		mu.Unlock()
		switch n {
		case 1:
			return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusPending}, &api.QueryMeta{LastIndex: 10}, nil
		case 2:
			return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}, &api.QueryMeta{LastIndex: 25}, nil
		default:
			return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}, &api.QueryMeta{LastIndex: 25}, nil
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	first := recvEvent(t, ch)
	if first.Index != 10 {
		t.Errorf("first.Index = %d, want 10", first.Index)
	}
	second := recvEvent(t, ch)
	if second.Index != 25 {
		t.Errorf("second.Index = %d, want 25", second.Index)
	}
	if second.Alloc == nil || second.Alloc.ClientStatus != api.AllocClientStatusRunning {
		t.Errorf("second.Alloc.ClientStatus = %v, want running", second.Alloc)
	}

	// The first request had no prior index, but the second request must
	// have carried WaitIndex=10 (the LastIndex from the first response).
	mu.Lock()
	indexes := append([]uint64(nil), seenIndexes...)
	mu.Unlock()
	if len(indexes) < 2 {
		t.Fatalf("expected at least 2 calls, got %d", len(indexes))
	}
	if indexes[0] != 0 {
		t.Errorf("first request WaitIndex = %d, want 0", indexes[0])
	}
	if indexes[1] != 10 {
		t.Errorf("second request WaitIndex = %d, want 10", indexes[1])
	}
}

// TestWatchAlloc_SuppressesDuplicateIndex confirms the watcher does not
// emit events for server-side timeouts that return the same LastIndex —
// otherwise consumers would see spurious "events" with no real change.
func TestWatchAlloc_SuppressesDuplicateIndex(t *testing.T) {
	f := newFakeNomadOps()
	var call atomic.Int32

	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		n := call.Add(1)
		// First call establishes state at index 10.
		// Next several calls return same index (simulated timeouts).
		// Final call advances index, signaling real state change.
		if n >= 5 {
			return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusComplete}, &api.QueryMeta{LastIndex: 20}, nil
		}
		return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}, &api.QueryMeta{LastIndex: 10}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	first := recvEvent(t, ch)
	if first.Index != 10 || first.Alloc.ClientStatus != api.AllocClientStatusRunning {
		t.Errorf("first event = %+v, want running@10", first)
	}

	// Despite multiple "timeout" returns, we should only see the next event
	// after the real state change at call 5.
	second := recvEvent(t, ch)
	if second.Index != 20 || second.Alloc.ClientStatus != api.AllocClientStatusComplete {
		t.Errorf("second event = %+v, want complete@20", second)
	}
	if got := call.Load(); got < 5 {
		t.Errorf("expected at least 5 calls (4 suppressed + 1 change), got %d", got)
	}
}

// TestWatchAlloc_NotFoundEmittedOnce confirms a not-found alloc emits a
// single Found=false event and the watcher keeps polling rather than
// closing — the alloc may appear later.
func TestWatchAlloc_NotFoundEmittedOnce(t *testing.T) {
	f := newFakeNomadOps()
	var call atomic.Int32
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		call.Add(1)
		return nil, nil, fmt.Errorf("%w: alloc %q", ErrNomadNotFound, "missing")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "missing", fastWatchOptions())

	ev := recvEvent(t, ch)
	if ev.Found {
		t.Errorf("Found = true, want false; ev = %+v", ev)
	}
	if ev.Alloc != nil {
		t.Errorf("Alloc = %+v, want nil", ev.Alloc)
	}

	// Wait long enough for several poll cycles; no additional events should fire.
	select {
	case ev := <-ch:
		t.Fatalf("unexpected second event: %+v (Found=%v)", ev, ev.Found)
	case <-time.After(60 * time.Millisecond):
	}
	if got := call.Load(); got < 2 {
		t.Errorf("expected the watcher to keep polling (>=2 calls), got %d", got)
	}
}

// TestWatchAlloc_NotFoundThenFound confirms a transition from absent to
// present produces a second event with the alloc snapshot — the case where
// a watcher is started before the scheduler has placed the allocation.
func TestWatchAlloc_NotFoundThenFound(t *testing.T) {
	f := newFakeNomadOps()
	var call atomic.Int32
	want := &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		n := call.Add(1)
		if n <= 2 {
			return nil, nil, fmt.Errorf("%w: alloc %q", ErrNomadNotFound, "a1")
		}
		return want, &api.QueryMeta{LastIndex: 42}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	first := recvEvent(t, ch)
	if first.Found {
		t.Errorf("first.Found = true, want false; ev = %+v", first)
	}
	second := recvEvent(t, ch)
	if !second.Found || second.Alloc != want || second.Index != 42 {
		t.Errorf("second event = %+v, want found running@42", second)
	}
}

// TestWatchAlloc_FoundToNotFound confirms a Found→NotFound transition emits
// an event (alloc was GC'd or stopped+purged underneath the watch).
func TestWatchAlloc_FoundToNotFound(t *testing.T) {
	f := newFakeNomadOps()
	var call atomic.Int32
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		n := call.Add(1)
		if n == 1 {
			return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}, &api.QueryMeta{LastIndex: 5}, nil
		}
		return nil, nil, fmt.Errorf("%w: alloc %q", ErrNomadNotFound, "a1")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	first := recvEvent(t, ch)
	if !first.Found {
		t.Errorf("first.Found = false, want true; ev = %+v", first)
	}
	second := recvEvent(t, ch)
	if second.Found {
		t.Errorf("second.Found = true, want false; ev = %+v", second)
	}
}

// TestWatchAlloc_TransientErrorRetries confirms transient errors are
// retried (with backoff) rather than terminating the watch, and a recovery
// produces the expected event.
func TestWatchAlloc_TransientErrorRetries(t *testing.T) {
	f := newFakeNomadOps()
	var call atomic.Int32
	want := &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		n := call.Add(1)
		if n <= 3 {
			return nil, nil, fmt.Errorf("%w: 503 from nomad", ErrNomadTransient)
		}
		return want, &api.QueryMeta{LastIndex: 9}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	ev := recvEvent(t, ch)
	if !ev.Found || ev.Alloc != want {
		t.Errorf("event = %+v, want found running alloc", ev)
	}
	if got := call.Load(); got < 4 {
		t.Errorf("expected at least 4 calls (3 retries + 1 success), got %d", got)
	}
}

// TestWatchAlloc_FatalErrorClosesChannel confirms a non-retriable error
// (4xx other than 404) emits a final event with Err set and closes the
// channel — the caller must not assume the watch is still live.
func TestWatchAlloc_FatalErrorClosesChannel(t *testing.T) {
	f := newFakeNomadOps()
	wantErr := errors.New("403 forbidden")
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		return nil, nil, fmt.Errorf("%w: %w", ErrNomadFatal, wantErr)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	ev := recvEvent(t, ch)
	if ev.Err == nil {
		t.Fatalf("expected Err set on fatal-error event; got %+v", ev)
	}
	if !errors.Is(ev.Err, ErrNomadFatal) {
		t.Errorf("ev.Err missing ErrNomadFatal: %v", ev.Err)
	}
	if !errors.Is(ev.Err, wantErr) {
		t.Errorf("ev.Err missing underlying cause %v: %v", wantErr, ev.Err)
	}
	expectClosed(t, ch, time.Second)
}

// TestWatchAlloc_ContextCancelCloses confirms canceling the context closes
// the channel without emitting an error event — cancellation is the normal
// shutdown path.
func TestWatchAlloc_ContextCancelCloses(t *testing.T) {
	f := newFakeNomadOps()
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		return &api.Allocation{ID: "a1", ClientStatus: api.AllocClientStatusRunning}, &api.QueryMeta{LastIndex: 1}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	// Drain the initial event so the goroutine is back in its poll loop.
	_ = recvEvent(t, ch)
	cancel()
	expectClosed(t, ch, time.Second)
}

// TestWatchAlloc_ContextErrorPassesThrough confirms a getAlloc that returns
// context.Canceled (e.g. because the underlying HTTP request was canceled)
// closes the channel cleanly without emitting an error event.
func TestWatchAlloc_ContextErrorPassesThrough(t *testing.T) {
	f := newFakeNomadOps()
	f.getAllocFunc = func(_ string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
		return nil, nil, context.Canceled
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := watchAlloc(ctx, f, "a1", fastWatchOptions())

	expectClosed(t, ch, time.Second)
}

// TestBackoffDelay_ExponentialThenCapped verifies the math: each attempt
// doubles the prior delay until MaxBackoff caps it.
func TestBackoffDelay_ExponentialThenCapped(t *testing.T) {
	base := 1 * time.Millisecond
	maxD := 16 * time.Millisecond
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{1, 1 * time.Millisecond},
		{2, 2 * time.Millisecond},
		{3, 4 * time.Millisecond},
		{4, 8 * time.Millisecond},
		{5, 16 * time.Millisecond}, // exactly at cap
		{6, 16 * time.Millisecond}, // capped
		{20, 16 * time.Millisecond},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("attempt-%d", tc.attempt), func(t *testing.T) {
			got := backoffDelay(tc.attempt, base, maxD, 0)
			if got != tc.want {
				t.Errorf("backoffDelay(%d) = %s, want %s", tc.attempt, got, tc.want)
			}
		})
	}
}

// TestBackoffDelay_JitterAdds verifies the jitter window is added to the
// base delay. With no jitter, the result is deterministic; with jitter, the
// result is in [base, base+jitter).
func TestBackoffDelay_JitterAdds(t *testing.T) {
	base := 10 * time.Millisecond
	maxD := 10 * time.Millisecond
	jitter := 5 * time.Millisecond

	for range 50 {
		got := backoffDelay(1, base, maxD, jitter)
		if got < base || got >= base+jitter {
			t.Errorf("backoffDelay with jitter = %s, want in [%s, %s)", got, base, base+jitter)
		}
	}
}

// TestBackoffDelay_HighAttemptDoesNotOverflow guards against the shift
// arithmetic blowing past int64 nanoseconds at high attempt counts.
func TestBackoffDelay_HighAttemptDoesNotOverflow(t *testing.T) {
	base := 1 * time.Second
	maxD := 30 * time.Second
	for _, a := range []int{50, 100, 1000} {
		got := backoffDelay(a, base, maxD, 0)
		if got != maxD {
			t.Errorf("backoffDelay(%d) = %s, want %s (capped)", a, got, maxD)
		}
	}
}

// TestIsRunningAlloc covers the nil and status-name branches.
func TestIsRunningAlloc(t *testing.T) {
	tests := []struct {
		name string
		in   *api.Allocation
		want bool
	}{
		{"nil", nil, false},
		{"running", &api.Allocation{ClientStatus: api.AllocClientStatusRunning}, true},
		{"pending", &api.Allocation{ClientStatus: api.AllocClientStatusPending}, false},
		{"complete", &api.Allocation{ClientStatus: api.AllocClientStatusComplete}, false},
		{"failed", &api.Allocation{ClientStatus: api.AllocClientStatusFailed}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRunningAlloc(tc.in); got != tc.want {
				t.Errorf("isRunningAlloc(%+v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

// TestIsTerminalAlloc covers each terminal status plus the non-terminal cases.
func TestIsTerminalAlloc(t *testing.T) {
	tests := []struct {
		name string
		in   *api.Allocation
		want bool
	}{
		{"nil", nil, false},
		{"pending", &api.Allocation{ClientStatus: api.AllocClientStatusPending}, false},
		{"running", &api.Allocation{ClientStatus: api.AllocClientStatusRunning}, false},
		{"complete", &api.Allocation{ClientStatus: api.AllocClientStatusComplete}, true},
		{"failed", &api.Allocation{ClientStatus: api.AllocClientStatusFailed}, true},
		{"lost", &api.Allocation{ClientStatus: api.AllocClientStatusLost}, true},
		{"unknown", &api.Allocation{ClientStatus: api.AllocClientStatusUnknown}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isTerminalAlloc(tc.in); got != tc.want {
				t.Errorf("isTerminalAlloc(%+v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

// TestWatchOptionsWithDefaults verifies zero values are filled and explicit
// values are preserved.
func TestWatchOptionsWithDefaults(t *testing.T) {
	got := watchOptionsWithDefaults(watchOptions{})
	if got.WaitTime != 5*time.Minute {
		t.Errorf("WaitTime = %s, want 5m", got.WaitTime)
	}
	if got.NotFoundInterval != 5*time.Second {
		t.Errorf("NotFoundInterval = %s, want 5s", got.NotFoundInterval)
	}
	if got.InitialBackoff != 500*time.Millisecond {
		t.Errorf("InitialBackoff = %s, want 500ms", got.InitialBackoff)
	}
	if got.MaxBackoff != 30*time.Second {
		t.Errorf("MaxBackoff = %s, want 30s", got.MaxBackoff)
	}

	explicit := watchOptions{
		WaitTime:         1 * time.Second,
		NotFoundInterval: 2 * time.Second,
		InitialBackoff:   3 * time.Millisecond,
		MaxBackoff:       4 * time.Second,
		BackoffJitter:    100 * time.Millisecond,
	}
	got = watchOptionsWithDefaults(explicit)
	if got != explicit {
		t.Errorf("watchOptionsWithDefaults(%+v) = %+v, want unchanged", explicit, got)
	}
}
