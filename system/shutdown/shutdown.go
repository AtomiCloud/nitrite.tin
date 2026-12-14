// Package shutdown is the composition-root termination sequence shared by every
// worker: stop consuming on SIGTERM/SIGINT, give in-flight work a bounded drain,
// then close dependencies and exit 0 — all under ONE deadline measured from the
// signal.
package shutdown

import (
	"context"
	"errors"
	"sync"
	"time"
)

// DefaultDrainBudget is the whole post-signal budget (drain + close), cache-and-drain §2.
const DefaultDrainBudget = 5 * time.Second

// Closer is a dependency released during termination (Redis client, telemetry).
type Closer func(ctx context.Context) error

// Registry collects closers; they run in reverse registration order. Safe for
// concurrent use. A closer added after closing started runs immediately.
type Registry struct {
	mu      sync.Mutex
	closers []Closer
	closed  bool
	ctx     context.Context
}

// Add registers a closer. If the registry is already closing, the closer runs
// now under the closing deadline (late registration must not leak).
func (r *Registry) Add(c Closer) {
	r.mu.Lock()
	if r.closed {
		ctx := r.ctx
		r.mu.Unlock()
		_ = runBounded(ctx, c)
		return
	}
	r.closers = append(r.closers, c)
	r.mu.Unlock()
}

// CloseAll runs every closer (last registered first) and joins their errors.
// A closer that outlives ctx is abandoned and reported as ctx.Err().
func (r *Registry) CloseAll(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	r.ctx = ctx
	closers := r.closers
	r.closers = nil
	r.mu.Unlock()

	var errs []error
	for i := len(closers) - 1; i >= 0; i-- {
		errs = append(errs, runBounded(ctx, closers[i]))
	}
	return errors.Join(errs...)
}

// runBounded runs c but stops waiting when ctx ends, so a blocking closer
// cannot hold the process past the deadline.
func runBounded(ctx context.Context, c Closer) error {
	done := make(chan error, 1)
	go func() { done <- c(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run executes work with ctx, expected to be cancelled by a signal. On signal
// the single deadline (signal time + budget) starts: work may drain until the
// deadline minus a closing reserve, then the registry is closed within what
// remains. An orderly signal-driven stop returns nil (exit 0); a genuine worker
// error is returned.
func Run(ctx context.Context, budget time.Duration, reg *Registry, work func(ctx context.Context) error) error {
	done := make(chan error, 1)
	go func() { done <- work(ctx) }()

	var workErr error
	signalled := false
	var deadline time.Time
	select {
	case workErr = <-done:
		deadline = time.Now().Add(budget)
	case <-ctx.Done():
		signalled = true
		deadline = time.Now().Add(budget)
		reserve := budget / 5
		timer := time.NewTimer(budget - reserve)
		defer timer.Stop()
		select {
		case workErr = <-done:
		case <-timer.C: // drain exhausted: stop waiting, close what is left
		}
	}

	// the signal context is already cancelled; closers get the same single deadline
	closeCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	closeErr := reg.CloseAll(closeCtx)

	if signalled && (workErr == nil || errors.Is(workErr, context.Canceled)) {
		workErr = nil
	}
	return errors.Join(workErr, closeErr)
}
