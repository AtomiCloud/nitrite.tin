package shutdown

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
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
	err := Run(ctx, 200*time.Millisecond, reg, work)

	// Assert
	if !errors.Is(err, ErrDrainExhausted) {
		t.Fatalf("an exhausted drain must be reported, got %v", err)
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

func TestExhaustedDrainCancelsInFlightIOBeforeClosingResources(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	var events []string
	var mu sync.Mutex
	record := func(e string) { mu.Lock(); events = append(events, e); mu.Unlock() }
	reg := &Registry{}
	reg.Add(func(context.Context) error { record("closed"); return nil })
	started := make(chan struct{})
	work := func(ctx context.Context) error {
		inflight, done := InFlight(ctx)
		defer done()
		close(started)
		<-ctx.Done() // consumers stop at the signal
		record("consumers-stopped")
		<-inflight.Done() // in-flight I/O only ends at drain exhaustion
		record("inflight-cancelled")
		return inflight.Err()
	}
	go func() { <-started; cancel() }()

	// Act
	err := Run(ctx, 200*time.Millisecond, reg, work)

	// Assert
	if !errors.Is(err, ErrDrainExhausted) {
		t.Fatalf("expected exhausted drain, got %v", err)
	}
	want := "consumers-stopped,inflight-cancelled,closed"
	if got := strings.Join(events, ","); got != want {
		t.Fatalf("order = %s, want %s", got, want)
	}
}

func TestInFlightSurvivesTheSignalWhenWorkFinishesInTime(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	var survived atomic.Bool
	started := make(chan struct{})
	work := func(ctx context.Context) error {
		inflight, done := InFlight(ctx)
		defer done()
		close(started)
		<-ctx.Done()
		time.Sleep(30 * time.Millisecond)
		survived.Store(inflight.Err() == nil)
		return nil
	}
	go func() { <-started; cancel() }()

	// Act
	err := Run(ctx, time.Second, &Registry{}, work)

	// Assert
	if err != nil || !survived.Load() {
		t.Fatalf("err=%v survived=%v", err, survived.Load())
	}
}

func TestInFlightOutsideRunReturnsTheContext(t *testing.T) {
	// Arrange
	ctx := context.Background()

	// Act
	got, done := InFlight(ctx)
	defer done()

	// Assert
	if got != ctx {
		t.Fatal("outside Run the context must be unchanged")
	}
}

func TestStopHooksRunBeforeTheDrain(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	var order []string
	reg := &Registry{}
	reg.OnStop(func() { order = append(order, "stop-hook") })
	started := make(chan struct{})
	work := func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		order = append(order, "worker")
		return nil
	}
	go func() { <-started; cancel() }()

	// Act
	err := Run(ctx, time.Second, reg, work)

	// Assert
	if err != nil || strings.Join(order, ",") != "stop-hook,worker" {
		t.Fatalf("err=%v order=%v", err, order)
	}
}

// Process-signal fixture: re-executes the test binary as a real process, sends
// it a real SIGTERM and checks the ordering it prints and its exit status.
func TestMain(m *testing.M) {
	if mode := os.Getenv("SHUTDOWN_FIXTURE"); mode != "" {
		os.Exit(runFixture(mode))
	}
	os.Exit(m.Run())
}

func runFixture(mode string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	say := func(s string) { os.Stdout.WriteString(s + "\n") }
	reg := &Registry{}
	reg.OnStop(func() { say("not-ready") })
	reg.Add(func(context.Context) error { say("redis-closed"); return nil })
	err := Run(ctx, 600*time.Millisecond, reg, func(ctx context.Context) error {
		inflight, done := InFlight(ctx)
		defer done()
		say("ready")
		<-ctx.Done()
		say("consumers-stopped")
		if mode == "stuck" {
			<-make(chan struct{}) // never returns
		}
		time.Sleep(100 * time.Millisecond) // in-flight item finishes
		if inflight.Err() == nil {
			say("inflight-finished")
		}
		return ctx.Err()
	})
	if err != nil {
		say("error: " + err.Error())
		return 3
	}
	say("exit-0")
	return 0
}

func runProcess(t *testing.T, mode string) (lines []string, exit int) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "SHUTDOWN_FIXTURE="+mode)
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		line := sc.Text()
		lines = append(lines, line)
		if line == "ready" {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
	}
	err := cmd.Wait()
	exit = 0
	if ee, ok := err.(*exec.ExitError); ok {
		exit = ee.ExitCode()
	}
	return lines, exit
}

func TestProcessSignalGracefulOrdering(t *testing.T) {
	// Arrange / Act
	lines, exit := runProcess(t, "graceful")

	// Assert
	want := "ready,not-ready,consumers-stopped,inflight-finished,redis-closed,exit-0"
	if got := strings.Join(lines, ","); got != want || exit != 0 {
		t.Fatalf("lines=%s exit=%d, want %s exit 0", got, exit, want)
	}
}

func TestProcessSignalStuckWorkerReportsExhaustedDrainAndStillCloses(t *testing.T) {
	// Arrange / Act
	lines, exit := runProcess(t, "stuck")

	// Assert
	joined := strings.Join(lines, ",")
	if exit != 3 || !strings.Contains(joined, "redis-closed") || !strings.Contains(joined, "error: drain budget exhausted") {
		t.Fatalf("lines=%s exit=%d", joined, exit)
	}
	if strings.Index(joined, "not-ready") > strings.Index(joined, "consumers-stopped") {
		t.Fatalf("not-ready must precede the drain: %s", joined)
	}
}

// work tracked as durable finishes its write BEFORE the closers run, even when
// the drain budget is exhausted and the work only unwinds after the hard cancel
func TestTrackedDurableWorkFinishesBeforeClosersRunOnHardDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	var order []string
	rec := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
	reg := &Registry{}
	reg.Add(func(context.Context) error { rec("redis-closed"); return nil })
	started := make(chan struct{})
	work := func(wctx context.Context) error {
		done := reg.Track()
		go func() {
			defer done()
			ictx, end := InFlight(wctx)
			defer end()
			close(started)
			<-ictx.Done()                      // stuck until the hard cancel
			time.Sleep(100 * time.Millisecond) // the cleanup's durable write
			rec("record-written")
		}()
		<-wctx.Done()
		select {} // ignores the stop: abandoned after the drain
	}
	go func() { <-started; cancel() }()
	_ = Run(ctx, 1500*time.Millisecond, reg, work)
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "record-written" || order[1] != "redis-closed" {
		t.Fatalf("order = %v, want the record written before Redis closes", order)
	}
}
