package nomad

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/hashicorp/nomad/api"
)

// allocEvent is a single observation emitted by watchAlloc. Events fire only
// when the watched alloc's raft index advances — repeated polls that timeout
// against an unchanged alloc (server returns the same LastIndex) are
// suppressed so consumers see only real state transitions.
type allocEvent struct {
	// Alloc is the latest snapshot returned by Nomad. Nil iff Found is
	// false. Treat as read-only; the watcher may reuse the underlying
	// memory between callbacks if a future implementation caches it.
	Alloc *api.Allocation

	// Found is false when the alloc does not exist (HTTP 404). The watcher
	// keeps polling, so a later event may carry Found=true if the alloc
	// appears (e.g., a registration that hasn't yet placed an allocation).
	Found bool

	// Index is the Nomad raft index reported for this observation.
	// Exposed for diagnostics and ordering; most consumers will ignore it.
	Index uint64

	// Err is set only on the final event before the channel closes due to
	// a fatal error. Transient errors are retried internally and do not
	// produce an event; context cancellation closes the channel silently.
	Err error
}

// watchOptions tunes watchAlloc's polling behavior. Zero values fall back
// to defaults via watchOptionsWithDefaults.
type watchOptions struct {
	// WaitTime caps how long Nomad blocks each request waiting for a state
	// change. Default 5 minutes, matching the nomad/api client default.
	WaitTime time.Duration

	// NotFoundInterval is the poll interval used while the alloc is absent
	// (HTTP 404). Blocking queries don't help here because the alloc has
	// no raft index yet. Default 5 seconds.
	NotFoundInterval time.Duration

	// InitialBackoff is the first retry delay after a transient error.
	// Default 500ms.
	InitialBackoff time.Duration

	// MaxBackoff caps the retry delay. Default 30 seconds.
	MaxBackoff time.Duration

	// BackoffJitter, when > 0, randomly extends each backoff delay by up to
	// BackoffJitter to avoid thundering herd on a recovering cluster.
	// Default 250ms.
	BackoffJitter time.Duration
}

func watchOptionsWithDefaults(opts watchOptions) watchOptions {
	if opts.WaitTime <= 0 {
		opts.WaitTime = 5 * time.Minute
	}
	if opts.NotFoundInterval <= 0 {
		opts.NotFoundInterval = 5 * time.Second
	}
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = 500 * time.Millisecond
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = 30 * time.Second
	}
	if opts.BackoffJitter < 0 {
		opts.BackoffJitter = 0
	}
	return opts
}

// watchAlloc starts a goroutine that long-polls Nomad for state changes on
// the given allocation. Each state change produces an allocEvent on the
// returned channel. The channel closes when ctx is canceled or when a
// fatal error terminates the watch.
//
// Pattern: each request carries WaitIndex (set to the LastIndex from the
// previous response) and WaitTime (caps the server-side block). Nomad
// returns when the alloc's raft index advances or WaitTime elapses; a
// returned LastIndex equal to the request's WaitIndex means timeout with
// no change and the watcher re-issues silently. The first event is always
// emitted unconditionally so consumers see the initial state without
// having to call getAlloc themselves.
//
// Error handling:
//   - ErrNomadTransient (5xx, network) → exponential backoff + jitter, retry.
//   - ErrNomadFatal (4xx other than 404) → emit event with Err set, close.
//   - ErrNomadNotFound → emit Found=false (deduped against prior state),
//     poll at NotFoundInterval. The alloc may appear later (e.g., during
//     scheduling) and the watcher transitions back to blocking-query mode.
//   - context.Canceled / DeadlineExceeded → close silently.
func watchAlloc(ctx context.Context, ops nomadOps, allocID string, opts watchOptions) <-chan allocEvent {
	out := make(chan allocEvent, 1)
	o := watchOptionsWithDefaults(opts)

	go func() {
		defer close(out)

		var (
			waitIndex   uint64
			lastFound   bool
			lastIndex   uint64
			emittedOnce bool
			attempt     int
		)

		for {
			if ctx.Err() != nil {
				return
			}

			q := &api.QueryOptions{
				WaitIndex: waitIndex,
				WaitTime:  o.WaitTime,
			}
			alloc, meta, err := ops.getAlloc(ctx, allocID, q)

			switch {
			case err == nil:
				attempt = 0
				idx := uint64(0)
				if meta != nil {
					idx = meta.LastIndex
				}
				// Suppress server timeouts on an unchanged alloc: same index,
				// same found-state, and we've already emitted at least once.
				if emittedOnce && lastFound && idx == lastIndex {
					waitIndex = idx
					continue
				}
				emittedOnce = true
				lastFound = true
				lastIndex = idx
				waitIndex = idx
				if !sendEvent(ctx, out, allocEvent{Alloc: alloc, Found: true, Index: idx}) {
					return
				}

			case errors.Is(err, ErrNomadNotFound):
				attempt = 0
				// Dedup: only emit when transitioning into not-found.
				if !emittedOnce || lastFound {
					emittedOnce = true
					lastFound = false
					lastIndex = 0
					waitIndex = 0
					if !sendEvent(ctx, out, allocEvent{Found: false}) {
						return
					}
				}
				if !sleepCtx(ctx, o.NotFoundInterval) {
					return
				}

			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				return

			case errors.Is(err, ErrNomadTransient):
				attempt++
				delay := backoffDelay(attempt, o.InitialBackoff, o.MaxBackoff, o.BackoffJitter)
				if !sleepCtx(ctx, delay) {
					return
				}

			default:
				// Fatal — surface and close.
				_ = sendEvent(ctx, out, allocEvent{Err: fmt.Errorf("watchAlloc %s: %w", allocID, err)})
				return
			}
		}
	}()

	return out
}

// sendEvent delivers ev on out, returning false if ctx is canceled first.
func sendEvent(ctx context.Context, out chan<- allocEvent, ev allocEvent) bool {
	select {
	case out <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

// sleepCtx sleeps for d, returning false if ctx is canceled first. d <= 0
// returns immediately (still honoring ctx).
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// backoffDelay returns the delay for the nth retry attempt (1-indexed)
// using exponential backoff: base * 2^(attempt-1), capped at maxDelay,
// plus uniform jitter in [0, jitter).
func backoffDelay(attempt int, base, maxDelay, jitter time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	// Cap the shift to keep base<<shift from overflowing time.Duration
	// (int64 nanoseconds). 30 is well above any plausible attempt count
	// after the maxDelay cap takes hold.
	shift := attempt - 1
	if shift > 30 {
		shift = 30
	}
	d := base << shift
	if d <= 0 || d > maxDelay {
		d = maxDelay
	}
	if jitter > 0 {
		d += time.Duration(rand.Int64N(int64(jitter)))
	}
	return d
}

// isRunningAlloc reports whether the alloc is in the running phase. Useful
// for callers consuming watchAlloc that just need a yes/no liveness answer.
func isRunningAlloc(a *api.Allocation) bool {
	return a != nil && a.ClientStatus == api.AllocClientStatusRunning
}

// isTerminalAlloc reports whether the alloc has reached a state from which
// it will not recover (complete, failed, or lost). Callers may use this to
// stop watching once a session has clearly ended.
func isTerminalAlloc(a *api.Allocation) bool {
	if a == nil {
		return false
	}
	switch a.ClientStatus {
	case api.AllocClientStatusComplete, api.AllocClientStatusFailed, api.AllocClientStatusLost:
		return true
	}
	return false
}
