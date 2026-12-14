// Package shutdown is the composition-root termination sequence shared by every
// worker: stop consuming on SIGTERM/SIGINT, let in-flight work drain, then close
// dependencies and exit — all under ONE deadline measured from the signal.
//
// Two cancellation levels reach the worker. The context passed to work is
// cancelled at the signal: consumers stop. In-flight work should run under
// InFlight(ctx), which survives the signal and is cancelled when the drain
// budget is exhausted, so active I/O is cancelled before resources close.
package shutdown

import (
	"context"
	"errors"
	"sync"
	"time"
)

// DefaultDrainBudget is the whole post-signal budget (drain + close), cache-and-drain §2.
const DefaultDrainBudget = 5 * time.Second

// ErrDrainExhausted reports that in-flight work did not finish within the drain
// budget and was cancelled (or abandoned) before dependencies closed.
var ErrDrainExhausted = errors.New("drain budget exhausted: in-flight work was cancelled before it finished")

type hardKey struct{}

// InFlight returns a context for work that must be allowed to finish during
// the drain: it keeps ctx's values (trace spans) but is not cancelled by the
// signal, only by drain exhaustion. Outside Run (tests, local helpers) ctx is
// returned unchanged. Call the returned cancel when the work is done.
func InFlight(ctx context.Context) (context.Context, context.CancelFunc) {
	hard, ok := ctx.Value(hardKey{}).(context.Context)
	if !ok {
		return ctx, func() {}
	}
	inflight, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(hard, cancel)
	return inflight, func() { stop(); cancel() }
}

// Closer is a dependency released during termination (Redis client, telemetry).
type Closer func(ctx context.Context) error

// Registry collects closers and stop hooks. Safe for concurrent use. A closer
// added after closing started runs immediately.
type Registry struct {
	mu      sync.Mutex
	closers []Closer
	onStop  []func()
	closed  bool
	ctx     context.Context
	// durable counts work that must finish writing its durable records (a
	// seat-release record, a recovery record) before any dependency closes
	durable sync.WaitGroup
}

// Track marks the start of work whose durable writes must complete before the
// closers run (so Redis stays open for them); call the returned func when the
// work is done. CloseAll waits for every tracked unit, bounded by its deadline.
func (r *Registry) Track() func() {
	r.durable.Add(1)
	var once sync.Once
	return func() { once.Do(r.durable.Done) }
}

// waitDurable waits for tracked work, stopping at ctx's deadline
func (r *Registry) waitDurable(ctx context.Context) error {
	done := make(chan struct{})
	go func() { r.durable.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// OnStop registers a hook that runs synchronously the moment termination
// begins, before the drain (e.g. report not-ready).
func (r *Registry) OnStop(f func()) {
	r.mu.Lock()
	r.onStop = append(r.onStop, f)
	r.mu.Unlock()
}

func (r *Registry) runStop() {
	r.mu.Lock()
	hooks := r.onStop
	r.onStop = nil
	r.mu.Unlock()
	for _, f := range hooks {
		f()
	}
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
	// tracked work first: its durable records need the dependencies still open
	errs = append(errs, r.waitDurable(ctx))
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

// Run executes work with a context cancelled by the signal. Stop hooks run at
// once. Work then drains until the deadline (signal + budget) minus a closing
// reserve; if it has not returned, in-flight contexts are cancelled and work
// gets half the reserve to unwind, and the result carries ErrDrainExhausted. Only
// then does the registry close, within what remains of the single deadline. An
// orderly signal-driven stop returns nil; worker errors are returned.
func Run(ctx context.Context, budget time.Duration, reg *Registry, work func(ctx context.Context) error) error {
	hard, cancelHard := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHard()
	// consumers stop on workCtx, which Run cancels only AFTER the stop hooks ran
	workCtx, cancelWork := context.WithCancel(context.WithValue(context.WithoutCancel(ctx), hardKey{}, hard))
	defer cancelWork()

	done := make(chan error, 1)
	go func() { done <- work(workCtx) }()

	var workErr error
	var deadline time.Time
	signalled, exhausted := false, false

	select {
	case workErr = <-done:
		deadline = time.Now().Add(budget)
		reg.runStop()
	case <-ctx.Done():
		signalled = true
		deadline = time.Now().Add(budget)
		reg.runStop()
		cancelWork()
		reserve := budget / 5
		drain := time.NewTimer(budget - reserve)
		defer drain.Stop()
		select {
		case workErr = <-done:
		case <-drain.C:
			exhausted = true
			cancelHard()                         // cancel active in-flight I/O before anything closes
			unwind := time.NewTimer(reserve / 2) // the other half of the reserve closes dependencies
			defer unwind.Stop()
			select {
			case workErr = <-done:
			case <-unwind.C: // still running: abandoned, resources close anyway
			}
		}
	}

	closeCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	closeErr := reg.CloseAll(closeCtx)

	if signalled && errors.Is(workErr, context.Canceled) {
		workErr = nil
	}
	if exhausted {
		return errors.Join(ErrDrainExhausted, workErr, closeErr)
	}
	return errors.Join(workErr, closeErr)
}
