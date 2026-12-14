// Package shutdown is the composition-root termination sequence shared by every
// worker: stop consuming on SIGTERM/SIGINT, give in-flight work a bounded drain
// budget, then close dependencies and exit 0.
package shutdown

import (
	"context"
	"errors"
	"time"
)

// DefaultDrainBudget is the in-flight wait allowed after a signal (cache-and-drain §2).
const DefaultDrainBudget = 5 * time.Second

// Closer is a dependency released during termination (Redis client, telemetry).
type Closer func(ctx context.Context) error

// Registry collects closers; they run in reverse registration order.
type Registry struct {
	closers []Closer
}

// Add registers a closer.
func (r *Registry) Add(c Closer) {
	r.closers = append(r.closers, c)
}

// CloseAll runs every closer (last registered first) and joins their errors.
func (r *Registry) CloseAll(ctx context.Context) error {
	var errs []error
	for i := len(r.closers) - 1; i >= 0; i-- {
		errs = append(errs, r.closers[i](ctx))
	}
	r.closers = nil
	return errors.Join(errs...)
}

// Run executes work with ctx. ctx is expected to be cancelled by a signal. When
// it is, work gets budget to return (consumers stop, in-flight work finishes);
// after that, or when work returns, the registry is closed. An orderly,
// signal-driven stop returns nil (exit 0); a genuine worker error is returned.
func Run(ctx context.Context, budget time.Duration, reg *Registry, work func(ctx context.Context) error) error {
	done := make(chan error, 1)
	go func() { done <- work(ctx) }()

	var workErr error
	signalled := false
	select {
	case workErr = <-done:
	case <-ctx.Done():
		signalled = true
		timer := time.NewTimer(budget)
		defer timer.Stop()
		select {
		case workErr = <-done:
		case <-timer.C:
			workErr = nil // drain budget exhausted: stop waiting, close dependencies
		}
	}

	// dependencies close with a fresh bounded context: the signal context is already cancelled
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	closeErr := reg.CloseAll(closeCtx)

	if signalled && (workErr == nil || errors.Is(workErr, context.Canceled)) {
		workErr = nil
	}
	return errors.Join(workErr, closeErr)
}
