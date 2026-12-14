package shutdown

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestSignalStopsWorkerThenClosesDependenciesInReverseOrder(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	var order []string
	reg := &Registry{}
	reg.Add(func(context.Context) error { order = append(order, "redis"); return nil })
	reg.Add(func(context.Context) error { order = append(order, "telemetry"); return nil })
	started := make(chan struct{})
	work := func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		order = append(order, "worker-drained")
		return ctx.Err()
	}

	// Act
	go func() { <-started; cancel() }()
	err := Run(ctx, time.Second, reg, work)

	// Assert
	if err != nil {
		t.Fatalf("signal-driven stop must be orderly, got %v", err)
	}
	want := []string{"worker-drained", "telemetry", "redis"}
	if len(order) != len(want) {
		t.Fatalf("order %v want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order %v want %v", order, want)
		}
	}
}

func TestStuckWorkerIsAbandonedAfterBudgetAndDependenciesStillClose(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	var closed atomic.Bool
	reg := &Registry{}
	reg.Add(func(context.Context) error { closed.Store(true); return nil })
	block := make(chan struct{})
	defer close(block)
	work := func(context.Context) error { <-block; return nil } // ignores ctx
	cancel()

	// Act
	err := Run(ctx, 20*time.Millisecond, reg, work)

	// Assert
	if err != nil {
		t.Fatalf("budget exhaustion is still an orderly exit, got %v", err)
	}
	if !closed.Load() {
		t.Fatal("dependencies must close even when the worker is stuck")
	}
}

func TestWorkerFailureWithoutSignalIsReturned(t *testing.T) {
	// Arrange
	boom := errors.New("boom")
	reg := &Registry{}
	var closed atomic.Bool
	reg.Add(func(context.Context) error { closed.Store(true); return nil })

	// Act
	err := Run(context.Background(), time.Second, reg, func(context.Context) error { return boom })

	// Assert
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom, got %v", err)
	}
	if !closed.Load() {
		t.Fatal("dependencies must close on failure too")
	}
}

func TestRealErrorDuringDrainIsNotSwallowed(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	boom := errors.New("buy failed")
	cancel()

	// Act
	err := Run(ctx, time.Second, &Registry{}, func(context.Context) error { return boom })

	// Assert
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom, got %v", err)
	}
}

func TestCloserErrorsAreJoinedAndCloseContextOutlivesCancelledSignal(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bad := errors.New("close failed")
	reg := &Registry{}
	var closeCtxErr error
	reg.Add(func(c context.Context) error { closeCtxErr = c.Err(); return bad })

	// Act
	err := Run(ctx, time.Second, reg, func(context.Context) error { return nil })

	// Assert
	if !errors.Is(err, bad) {
		t.Fatalf("expected close error, got %v", err)
	}
	if closeCtxErr != nil {
		t.Fatalf("closers must get a live context, got %v", closeCtxErr)
	}
}

func TestBlockingCloserCannotHoldTheProcessPastTheSingleDeadline(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	block := make(chan struct{})
	defer close(block)
	reg := &Registry{}
	reg.Add(func(context.Context) error { <-block; return nil }) // ignores its context
	start := time.Now()

	// Act
	err := Run(ctx, 100*time.Millisecond, reg, func(context.Context) error { return nil })

	// Assert
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a stuck closer must be reported as a deadline error, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("termination must finish within the budget")
	}
}

func TestDrainPlusCloseShareOneDeadline(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	block := make(chan struct{})
	defer close(block)
	start := time.Now()

	// Act
	_ = Run(ctx, 200*time.Millisecond, &Registry{}, func(context.Context) error { <-block; return nil })

	// Assert
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("stuck work + close took %v, want about the single 200ms budget", elapsed)
	}
}

func TestLateRegisteredCloserStillRunsUnderTheDeadline(t *testing.T) {
	// Arrange
	reg := &Registry{}
	_ = reg.CloseAll(context.Background())
	var ran atomic.Bool

	// Act
	reg.Add(func(context.Context) error { ran.Store(true); return nil })

	// Assert
	if !ran.Load() {
		t.Fatal("a closer registered during closing must not leak")
	}
}

// Real SIGTERM to this test process: the worker finishes its in-flight item
// during the drain and every closer runs; the result is an orderly nil.
func TestSigtermIntegrationDrainsInFlightWorkThenCloses(t *testing.T) {
	// Arrange
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	var finished, closed atomic.Bool
	reg := &Registry{}
	reg.Add(func(context.Context) error { closed.Store(true); return nil })
	started := make(chan struct{})
	work := func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		time.Sleep(50 * time.Millisecond) // in-flight item completes after the signal
		finished.Store(true)
		return ctx.Err()
	}
	go func() { <-started; _ = syscall.Kill(os.Getpid(), syscall.SIGTERM) }()

	// Act
	err := Run(ctx, 2*time.Second, reg, work)

	// Assert
	if err != nil {
		t.Fatalf("orderly termination expected, got %v", err)
	}
	if !finished.Load() || !closed.Load() {
		t.Fatalf("finished=%v closed=%v", finished.Load(), closed.Load())
	}
}
