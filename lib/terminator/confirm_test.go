package terminator

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/alicebob/miniredis/v2"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// fakeConfirm answers the cancellation report with a scripted sequence of statuses
type fakeConfirm struct {
	statuses []int  // consumed in order; the last repeats; empty = 200
	body     string // the response body
	err      error
	calls    int
	ids      []openapi_types.UUID
	attempts []string
}

func (f *fakeConfirm) PostApiVVersionBookingIdKtmbCancellationConfirmed(_ context.Context, _ string, id openapi_types.UUID, body zinc.PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody, _ ...zinc.RequestEditorFn) (*http.Response, error) {
	f.calls++
	f.ids = append(f.ids, id)
	f.attempts = append(f.attempts, body.AttemptId)
	if f.err != nil {
		return nil, f.err
	}
	status := http.StatusOK
	if len(f.statuses) > 0 {
		i := f.calls - 1
		if i >= len(f.statuses) {
			i = len(f.statuses) - 1
		}
		status = f.statuses[i]
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(f.body))}, nil
}

func newTermWith(t *testing.T, k *fakeRefundClient, reporter *fakeReporter, confirm *fakeConfirm) (*Terminator, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	store := NewConfirmStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	logger := zerolog.Nop()
	term := NewTerminator(k, &fakeTermSession{}, reporter, confirm, store, &logger, config.EnricherConfig{Email: "e", Password: "p"}, config.TerminatorConfig{})
	return &term, mr
}

// newTerm is the common wiring: an always-200 confirmation reporter
func newTerm(t *testing.T, k *fakeRefundClient, reporter *fakeReporter) (*Terminator, *fakeConfirm) {
	c := &fakeConfirm{}
	term, _ := newTermWith(t, k, reporter, c)
	return term, c
}

func termination(t *testing.T) BookingTermination {
	return BookingTermination{Id: terminationID(t), BookingNo: "B-1", TicketNo: "T-1"}
}

func pendingCount(t *testing.T, term *Terminator) int {
	t.Helper()
	p, err := term.store.Pending(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return len(p)
}

func TestCancellationIsReportedOnlyAfterKTMBConfirmedAndAcked(t *testing.T) {
	k, rep := successfulKTMB(), &fakeReporter{}
	term, confirm := newTerm(t, k, rep)
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if k.refundCalls != 1 || confirm.calls != 1 || confirm.ids[0] != terminationID(t) {
		t.Fatalf("cancel=%d confirm=%d", k.refundCalls, confirm.calls)
	}
	if !attemptIDPattern.MatchString(confirm.attempts[0]) {
		t.Fatalf("attemptId %q must be 1-64 chars of A-Za-z0-9_-", confirm.attempts[0])
	}
	if pendingCount(t, term) != 0 {
		t.Fatal("an acknowledged confirmation leaves nothing pending")
	}
}

// the report fails once (409 / 503 / network): the confirmation is persisted, the job
// completes, and the retry reports it WITHOUT cancelling again
func TestFailedReportIsPersistedAndRetriedWithoutRecancelling(t *testing.T) {
	for name, c := range map[string]*fakeConfirm{
		"409 not terminated yet": {statuses: []int{409, 200}},
		"503":                    {statuses: []int{503, 200}},
		"network":                {err: errors.New("connection refused")},
	} {
		k := successfulKTMB()
		term, _ := newTermWith(t, k, &fakeReporter{}, c)
		if err := term.Terminate(context.Background(), termination(t)); err != nil {
			t.Fatalf("%s: the job is done once the report is durably recorded: %v", name, err)
		}
		if pendingCount(t, term) != 1 {
			t.Fatalf("%s: the confirmation must stay recorded until acked", name)
		}
		first := c.attempts[0]
		c.err = nil
		c.statuses = []int{200}
		c.calls = 0
		term.DrainConfirmations(context.Background())
		if pendingCount(t, term) != 0 || c.calls != 1 {
			t.Fatalf("%s: the drain must deliver it (pending=%d calls=%d)", name, pendingCount(t, term), c.calls)
		}
		if c.attempts[len(c.attempts)-1] != first {
			t.Fatalf("%s: the stored run id is reused", name)
		}
		if k.refundCalls != 1 {
			t.Fatalf("%s: the cancel ran %d times, want exactly once", name, k.refundCalls)
		}
	}
}

// a redelivered termination message for an already-cancelled booking only reports
func TestRedeliveredTerminationNeverCancelsAgain(t *testing.T) {
	k := successfulKTMB()
	confirm := &fakeConfirm{statuses: []int{503, 200}}
	term, _ := newTermWith(t, k, &fakeReporter{}, confirm)
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if k.refundCalls != 1 {
		t.Fatalf("KTMB cancel ran %d times, want exactly once", k.refundCalls)
	}
	if confirm.calls != 2 || pendingCount(t, term) != 0 {
		t.Fatalf("the redelivery reports the stored confirmation: calls=%d pending=%d", confirm.calls, pendingCount(t, term))
	}
}

// the amount is a separate fact: an unusable policy amount, or a failing amount
// report, never affects the cancellation report
func TestUnusablePolicyAmountStillReportsTheCancellation(t *testing.T) {
	k := &fakeRefundClient{
		policy: successfulKTMB().policy,
		refund: successfulKTMB().refund,
	}
	k.policy.Data.TotalRefundAmount = 0
	k.policy.Data.Trips[0].Tickets[0].RefundAmount = 0
	rep := &fakeReporter{}
	term, confirm := newTerm(t, k, rep)
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if confirm.calls != 1 || rep.calls != 0 {
		t.Fatalf("cancellation reported (%d) without any amount report (%d)", confirm.calls, rep.calls)
	}
}

func TestFailingAmountReportDoesNotAffectTheCancellationReport(t *testing.T) {
	rep := &fakeReporter{err: errors.New("zinc down")}
	term, confirm := newTerm(t, successfulKTMB(), rep)
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if confirm.calls != 1 || pendingCount(t, term) != 0 {
		t.Fatalf("calls=%d pending=%d", confirm.calls, pendingCount(t, term))
	}
}

// 400 / 404 cannot be fixed by retrying: kept as rejected (alert), never re-cancelled, never retried
func TestPermanentRefusalIsKeptRejectedAndNotRetried(t *testing.T) {
	for _, status := range []int{400, 404} {
		k := successfulKTMB()
		confirm := &fakeConfirm{statuses: []int{status}}
		if status == 404 {
			confirm.body = `{"data":{"code":"booking_not_found"}}`
		}
		term, _ := newTermWith(t, k, &fakeReporter{}, confirm)
		if err := term.Terminate(context.Background(), termination(t)); err != nil {
			t.Fatal(err)
		}
		if pendingCount(t, term) != 0 {
			t.Fatalf("%d: a rejected confirmation is not retried", status)
		}
		c, ok, _ := term.store.Get(context.Background(), terminationID(t))
		if !ok || !c.Rejected {
			t.Fatalf("%d: it must stay recorded as rejected so the cancel is never re-run: %+v", status, c)
		}
		before := confirm.calls
		term.DrainConfirmations(context.Background())
		_ = term.Terminate(context.Background(), termination(t))
		if confirm.calls != before || k.refundCalls != 1 {
			t.Fatalf("%d: no retry and no re-cancel (confirm %d->%d, cancels %d)", status, before, confirm.calls, k.refundCalls)
		}
	}
}

// a terminator with no durable store refuses to cancel at all
func TestNoStoreMeansNoCancel(t *testing.T) {
	k := successfulKTMB()
	term, _ := newTerm(t, k, &fakeReporter{})
	term.store = nil
	if err := term.Terminate(context.Background(), termination(t)); err == nil || k.refundCalls != 0 {
		t.Fatalf("must not cancel without a durable record: err=%v cancels=%d", err, k.refundCalls)
	}
}

// the first recorded run id wins (zinc keeps the first for audit)
func TestFirstRecordedRunIdWins(t *testing.T) {
	term, _ := newTerm(t, successfulKTMB(), &fakeReporter{})
	ctx := context.Background()
	a, _ := term.store.Begin(ctx, terminationID(t), "B-1", "T-1", "run-a", time.Now())
	b, _ := term.store.Begin(ctx, terminationID(t), "B-1", "T-1", "run-b", time.Now())
	if a.RunId != "run-a" || b.RunId != "run-a" {
		t.Fatalf("got %q then %q", a.RunId, b.RunId)
	}
}

// an ACKNOWLEDGED confirmation is kept: a duplicate termination message after the
// first 2xx must neither cancel again nor report again
func TestDuplicateTerminationAfterAckNeverCancelsOrReports(t *testing.T) {
	k := successfulKTMB()
	term, confirm := newTerm(t, k, &fakeReporter{})
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if c, ok, _ := term.store.Get(context.Background(), terminationID(t)); !ok || !c.Acked {
		t.Fatalf("the acknowledged confirmation must stay recorded: %+v ok=%v", c, ok)
	}
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if k.refundCalls != 1 || confirm.calls != 1 {
		t.Fatalf("cancels=%d reports=%d, want 1 and 1", k.refundCalls, confirm.calls)
	}
	term.DrainConfirmations(context.Background())
	if confirm.calls != 1 {
		t.Fatalf("an acknowledged record is not drained again: %d", confirm.calls)
	}
}

type hangingConfirm struct{ called chan struct{} }

func (h *hangingConfirm) PostApiVVersionBookingIdKtmbCancellationConfirmed(ctx context.Context, _ string, _ openapi_types.UUID, _ zinc.PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody, _ ...zinc.RequestEditorFn) (*http.Response, error) {
	h.called <- struct{}{}
	<-ctx.Done() // a zinc that accepts the connection and never answers
	return nil, ctx.Err()
}

// a stalled zinc cannot block the drain: each report is bounded
func TestStalledZincDoesNotBlockTheDrain(t *testing.T) {
	reportTimeout = 50 * time.Millisecond
	defer func() { reportTimeout = 15 * time.Second }()
	h := &hangingConfirm{called: make(chan struct{}, 4)}
	mr := miniredis.RunT(t)
	store := NewConfirmStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	logger := zerolog.Nop()
	term := NewTerminator(successfulKTMB(), &fakeTermSession{}, &fakeReporter{}, h, store, &logger, config.EnricherConfig{}, config.TerminatorConfig{})
	rec, err := store.Begin(context.Background(), terminationID(t), "B-1", "T-1", "run-1", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rec.Phase = PhaseConfirmed
	if err := store.ForcePut(context.Background(), terminationID(t), rec); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { term.DrainConfirmations(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the drain must return once the report times out")
	}
	if pendingCount(t, &term) != 1 {
		t.Fatal("the timed-out report stays pending for the next try")
	}
}

func recordOf(t *testing.T, term *Terminator) Confirmation {
	t.Helper()
	c, ok, err := term.store.Get(context.Background(), terminationID(t))
	if err != nil || !ok {
		t.Fatalf("no durable record: %v %v", ok, err)
	}
	return c
}

// ---- round 2: durable before KTMB, reconcile from KTMB, never blind ----

// the record exists BEFORE KTMB is touched
func TestTerminationIsRecordedBeforeKTMBIsTouched(t *testing.T) {
	k := successfulKTMB()
	term, _ := newTerm(t, k, &fakeReporter{})
	var seen Confirmation
	k.onList = func() { seen = recordOf(t, term) }
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if seen.Phase != PhaseStarted || seen.BookingNo != "B-1" || seen.TicketNo != "T-1" {
		t.Fatalf("the first KTMB call must already find the record: %+v", seen)
	}
}

// STATE is down: nothing is sent to KTMB and the job is handed back
func TestUnrecordableTerminationNeverReachesKTMB(t *testing.T) {
	recordAttempts, recordBackoff = 2, time.Millisecond
	k := successfulKTMB()
	term, mr := newTermWith(t, k, &fakeReporter{}, &fakeConfirm{})
	mr.SetError("READONLY simulated")
	err := term.Terminate(context.Background(), termination(t))
	mr.SetError("")
	if err == nil || k.refundCalls != 0 {
		t.Fatalf("must error without touching KTMB: err=%v cancels=%d", err, k.refundCalls)
	}
}

// the cancel intent is recorded before it is sent: if it cannot be, KTMB is not called
func TestCancelIsNotSentWhenItsIntentCannotBeRecorded(t *testing.T) {
	k := successfulKTMB()
	term, mr := newTermWith(t, k, &fakeReporter{}, &fakeConfirm{})
	k.onList = func() { mr.SetError("READONLY simulated") } // STATE dies right after the claim
	_ = term.Terminate(context.Background(), termination(t))
	mr.SetError("")
	if k.refundCalls != 0 {
		t.Fatalf("an unrecorded cancel must never be sent: %d", k.refundCalls)
	}
}

// a KTMB refusal is NOT a cancellation: nothing is reported, the work stays recorded
func TestKTMBRefusalReportsNoCancellationAndStaysRecorded(t *testing.T) {
	k := successfulKTMB()
	k.refund = ktmbFalse()
	term, confirm := newTerm(t, k, &fakeReporter{})
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatalf("the durable record owns the work: %v", err)
	}
	r := recordOf(t, term)
	if confirm.calls != 0 || r.Phase != PhaseStarted || r.Attempts != 1 {
		t.Fatalf("no report, recorded for retry: calls=%d rec=%+v", confirm.calls, r)
	}
}

// KTMB committed the cancel but the reply was lost: the sweep proves it from KTMB's own
// state, confirms it, and does NOT cancel again
func TestLostCancelReplyIsReconciledNotRecancelled(t *testing.T) {
	k := successfulKTMB()
	k.refundErr, k.refundEffective = errors.New("connection reset"), true
	term, confirm := newTerm(t, k, &fakeReporter{})
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if r := recordOf(t, term); r.Phase != PhaseCancelling {
		t.Fatalf("the outcome is unknown: %+v", r)
	}
	if confirm.calls != 0 {
		t.Fatal("nothing proven yet: nothing reported")
	}
	// a restart: a brand-new terminator over the same STATE
	term2 := *term

	term2.DrainConfirmations(context.Background())
	// (the first try just failed, so the backoff applies: force it due)
	r := recordOf(t, &term2)
	r.LastTry = time.Time{}
	_ = term2.store.ForcePut(context.Background(), terminationID(t), r)
	term2.DrainConfirmations(context.Background())
	if confirm.calls != 1 || k.refundCalls != 1 {
		t.Fatalf("reported once, cancelled once: reports=%d cancels=%d", confirm.calls, k.refundCalls)
	}
	if r := recordOf(t, &term2); !r.Acked {
		t.Fatalf("acked: %+v", r)
	}
}

// the cancel truly did not happen (KTMB still lists the ticket active): only then is it sent again
func TestAmbiguousCancelIsRepeatedOnlyWhenKTMBShowsTheTicketActive(t *testing.T) {
	k := successfulKTMB()
	k.refundErr, k.refundEffective = errors.New("timeout"), false
	term, confirm := newTerm(t, k, &fakeReporter{})
	_ = term.Terminate(context.Background(), termination(t))
	k.refundErr = nil // KTMB is reachable again
	// still inside the settle window: the cancel may yet land, so it is not repeated
	r0 := recordOf(t, term)
	r0.LastTry = time.Time{}
	_ = term.store.ForcePut(context.Background(), terminationID(t), r0)
	term.DrainConfirmations(context.Background())
	if k.refundCalls != 1 {
		t.Fatalf("a cancel sent moments ago must be given time to land: cancels=%d", k.refundCalls)
	}
	cancelSettle = 0
	defer func() { cancelSettle = 3 * time.Minute }()
	r := recordOf(t, term)
	r.LastTry = time.Time{}
	_ = term.store.ForcePut(context.Background(), terminationID(t), r)
	term.DrainConfirmations(context.Background())
	if k.refundCalls != 2 || confirm.calls != 1 {
		t.Fatalf("KTMB proved it still active: cancels=%d reports=%d", k.refundCalls, confirm.calls)
	}
}

// the cancel went out, then the ticket vanished from the list: unprovable either way, so
// neither re-cancel nor confirm; it is retried with a backoff and needs a human
func TestUnprovableOutcomeIsNeitherRecancelledNorConfirmed(t *testing.T) {
	k := successfulKTMB()
	k.refundErr, k.refundEffective = errors.New("reset"), true
	k.hideCancelled = true
	term, confirm := newTerm(t, k, &fakeReporter{})
	_ = term.Terminate(context.Background(), termination(t))
	for i := 0; i < 3; i++ {
		r := recordOf(t, term)
		r.LastTry = time.Time{}
		_ = term.store.ForcePut(context.Background(), terminationID(t), r)
		term.DrainConfirmations(context.Background())
	}
	if k.refundCalls != 1 || confirm.calls != 0 {
		t.Fatalf("must not guess: cancels=%d reports=%d", k.refundCalls, confirm.calls)
	}
	if r := recordOf(t, term); r.Phase != PhaseCancelling || r.Attempts < 3 {
		t.Fatalf("stays recorded for a human: %+v", r)
	}
}

// the retry backoff applies between sweeps
func TestResumeIsBackedOff(t *testing.T) {
	now := time.Now()
	if !resumeDue(Confirmation{}, now) || resumeDue(Confirmation{Attempts: 1, LastTry: now.Add(-10 * time.Second)}, now) ||
		!resumeDue(Confirmation{Attempts: 1, LastTry: now.Add(-2 * time.Minute)}, now) ||
		resumeDue(Confirmation{Attempts: 20, LastTry: now.Add(-20 * time.Minute)}, now) {
		t.Fatal("30s doubling, capped at 30 minutes")
	}
}

// zinc lost its confirmation record (STATE restored from an old snapshot): a re-published
// job finds the ticket already cancelled at KTMB, confirms it, and does not cancel
func TestRepublishedJobAfterStateLossConfirmsFromKTMB(t *testing.T) {
	k := successfulKTMB()
	k.cancelled = true // KTMB cancelled it earlier
	term, confirm := newTerm(t, k, &fakeReporter{})
	if err := term.Terminate(context.Background(), termination(t)); err != nil {
		t.Fatal(err)
	}
	if k.refundCalls != 0 || confirm.calls != 1 {
		t.Fatalf("confirmed without cancelling: cancels=%d reports=%d", k.refundCalls, confirm.calls)
	}
}

// 404: only zinc's explicit booking_not_found is terminal; any other 404 (route not
// deployed yet) and 409 are retried
func TestReportStatusClassification(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   reportOutcome
	}{
		{200, "", reportAcked}, {204, "", reportAcked},
		{409, `{"data":{"code":"booking_not_terminated"}}`, reportRetry},
		{404, `{"data":{"code":"booking_not_found"}}`, reportPermanent},
		{404, "", reportRetry}, {404, `{"title":"Not Found"}`, reportRetry},
		{400, "", reportPermanent}, {503, "", reportRetry}, {500, "", reportRetry},
	}
	for _, tc := range cases {
		term, _ := newTermWith(t, successfulKTMB(), &fakeReporter{}, &fakeConfirm{statuses: []int{tc.status}, body: tc.body})
		got, _ := term.report(context.Background(), terminationID(t), Confirmation{RunId: "run-1"})
		if got != tc.want {
			t.Errorf("%d %q: got %d want %d", tc.status, tc.body, got, tc.want)
		}
	}
}

// ---- round 3: cross-pod lease, explicit statuses ----

// two independent terminator instances over one shared STATE
func twoInstances(t *testing.T, k1, k2 *fakeRefundClient, c1, c2 *fakeConfirm) (*Terminator, *Terminator, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	mk := func(k *fakeRefundClient, c *fakeConfirm) *Terminator {
		store := NewConfirmStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
		logger := zerolog.Nop()
		term := NewTerminator(k, &fakeTermSession{}, &fakeReporter{}, c, store, &logger, config.EnricherConfig{Email: "e", Password: "p"}, config.TerminatorConfig{})
		return &term
	}
	return mk(k1, c1), mk(k2, c2), mr
}

// pod A is stuck inside the KTMB cancel; pod B (a rolling update overlap) must not
// submit a second cancel
func TestOverlappingPodsNeverBothSubmitACancel(t *testing.T) {
	kA, kB := successfulKTMB(), successfulKTMB()
	entered, release := make(chan struct{}), make(chan struct{})
	kA.onRefund = func() { close(entered); <-release } // A is stuck mid-cancel
	a, b, _ := twoInstances(t, kA, kB, &fakeConfirm{}, &fakeConfirm{})
	done := make(chan struct{})
	go func() { _ = a.Terminate(context.Background(), termination(t)); close(done) }()
	<-entered

	// B, over the same STATE, handles the very same job (and the sweep) meanwhile
	_ = b.Terminate(context.Background(), termination(t))
	b.DrainConfirmations(context.Background())
	if kB.refundCalls != 0 {
		t.Fatalf("B must not cancel while A holds the termination: %d", kB.refundCalls)
	}
	close(release)
	<-done
	if kA.refundCalls != 1 || kB.refundCalls != 0 {
		t.Fatalf("exactly one KTMB cancel: A=%d B=%d", kA.refundCalls, kB.refundCalls)
	}
}

// only the lease holder may write the record: a stale owner is refused
func TestRecordWritesAreConditionalOnTheLease(t *testing.T) {
	a, b, mr := twoInstances(t, successfulKTMB(), successfulKTMB(), &fakeConfirm{}, &fakeConfirm{})
	ctx := context.Background()
	rec, _ := a.store.Begin(ctx, terminationID(t), "B-1", "T-1", "run", time.Now())
	la, ok, _ := a.store.Acquire(ctx, terminationID(t))
	if !ok {
		t.Fatal("A takes the lease")
	}
	if _, ok, _ := b.store.Acquire(ctx, terminationID(t)); ok {
		t.Fatal("B must not take a held lease")
	}
	rec.Phase = PhaseCancelling
	if err := la.Put(ctx, rec); err != nil {
		t.Fatal(err)
	}
	mr.FastForward(leaseTTL + time.Second) // A's lease expires (A is stuck)
	lb, ok, _ := b.store.Acquire(ctx, terminationID(t))
	if !ok {
		t.Fatal("B takes the expired lease")
	}
	defer lb.Release(ctx)
	rec.Phase = PhaseConfirmed
	if err := la.Put(ctx, rec); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("a stale owner's write must be refused: %v", err)
	}
	if held, _ := la.Renew(ctx); held {
		t.Fatal("a stale owner cannot renew")
	}
	la.Release(ctx) // a stale owner releasing must not drop B's lease
	if _, ok, _ := a.store.Acquire(ctx, terminationID(t)); ok {
		t.Fatal("B's lease survives A's late release")
	}
	if got := recordOf(t, a); got.Phase != PhaseCancelling {
		t.Fatalf("the stale write must not have landed: %+v", got)
	}
}

// A died mid-cancel; its lease expires; B reconciles from KTMB: the cancel landed, so
// it confirms and does NOT cancel again
func TestExpiredLeaseIsReconciledBeforeAnyRecancel(t *testing.T) {
	kA, kB := successfulKTMB(), successfulKTMB()
	cB := &fakeConfirm{}
	a, b, mr := twoInstances(t, kA, kB, &fakeConfirm{}, cB)
	kA.refundErr, kA.refundEffective = errors.New("pod killed"), true // the cancel committed, A never saw the reply
	_ = a.Terminate(context.Background(), termination(t))
	kB.cancelled = true // KTMB is shared truth
	mr.FastForward(leaseTTL + time.Second)
	r := recordOf(t, b)
	r.LastTry = time.Time{}
	_ = b.store.ForcePut(context.Background(), terminationID(t), r)
	b.DrainConfirmations(context.Background())
	if kB.refundCalls != 0 || cB.calls != 1 {
		t.Fatalf("B reconciles instead of re-cancelling: cancels=%d reports=%d", kB.refundCalls, cB.calls)
	}
}

// A is stuck with an expired lease while KTMB still shows the ticket active: inside the
// settle window B waits; only after it, and only because KTMB shows it active, B cancels
func TestStuckCancelIsRepeatedOnlyAfterTheSettleWindow(t *testing.T) {
	kA, kB := successfulKTMB(), successfulKTMB()
	kA.refundErr, kA.refundEffective = errors.New("hang"), false
	a, b, mr := twoInstances(t, kA, kB, &fakeConfirm{}, &fakeConfirm{})
	_ = a.Terminate(context.Background(), termination(t))
	mr.FastForward(leaseTTL + time.Second)
	due := func() {
		r := recordOf(t, b)
		r.LastTry = time.Time{}
		_ = b.store.ForcePut(context.Background(), terminationID(t), r)
	}
	due()
	b.DrainConfirmations(context.Background())
	if kB.refundCalls != 0 {
		t.Fatalf("inside the settle window B must wait: %d", kB.refundCalls)
	}
	cancelSettle = 0
	defer func() { cancelSettle = 3 * time.Minute }()
	due()
	b.DrainConfirmations(context.Background())
	if kB.refundCalls != 1 {
		t.Fatalf("after the window, KTMB still showing it active: B cancels once: %d", kB.refundCalls)
	}
}

// an unknown or pending KTMB status is ambiguous: never cancelled, never confirmed
func TestUnknownOrPendingStatusIsNeitherCancelledNorConfirmed(t *testing.T) {
	for _, status := range []string{"", "PENDING", "PROCESSING", "SOMETHING_NEW"} {
		k := successfulKTMB()
		list := ktmb.GenericRes[ktmb.TicketListRes]{Status: true, Data: ktmb.TicketListRes{TotalPage: 1,
			Bookings: []ktmb.TicketListBookingRes{{BookingNo: "B-1", BookingData: "bd", Trips: []ktmb.TicketListTripRes{{Tickets: []ktmb.TicketListTicketRes{
				{TicketNo: "T-1", TicketData: "td", TicketStatusKey: status, TicketStatusLabel: status}}}}}}}}
		k.list = &list
		term, confirm := newTerm(t, k, &fakeReporter{})
		if err := term.Terminate(context.Background(), termination(t)); err != nil {
			t.Fatal(err)
		}
		if k.refundCalls != 0 || confirm.calls != 0 {
			t.Fatalf("%q: ambiguous: cancels=%d reports=%d", status, k.refundCalls, confirm.calls)
		}
		if r := recordOf(t, term); r.Attempts != 1 || r.Phase != PhaseStarted {
			t.Fatalf("%q: stays recorded for retry: %+v", status, r)
		}
	}
}

// the vocabularies are exact-match and configurable: "cancelled-pending" is not "cancelled"
func TestStatusVocabularyIsExactAndConfigurable(t *testing.T) {
	logger := zerolog.Nop()
	term := NewTerminator(nil, nil, nil, nil, nil, &logger, config.EnricherConfig{}, config.TerminatorConfig{
		ActiveStatuses: []string{"LIVE"}, CancelledStatuses: []string{"GONE"}})
	cases := map[string]ticketState{"live": stateActive, "GONE": stateCancelled, "active": stateUnknown,
		"cancelled-pending": stateUnknown, "": stateUnknown}
	for s, want := range cases {
		if got := term.classify(false, s, ""); got != want {
			t.Errorf("%q: got %d want %d", s, got, want)
		}
	}
	if term.classify(true, "", "") != stateCancelled {
		t.Error("a cancelled trip is cancelled")
	}
	def := NewTerminator(nil, nil, nil, nil, nil, &logger, config.EnricherConfig{}, config.TerminatorConfig{})
	if def.classify(false, "Cancelled", "") != stateCancelled || def.classify(false, "ACTIVE", "") != stateActive ||
		def.classify(false, "cancel", "") != stateUnknown {
		t.Error("defaults apply when nothing is configured")
	}
}

// failHGet makes every HGET fail: the lease can be taken but the record cannot be read
type failHGet struct{}

func (failHGet) DialHook(next redis.DialHook) redis.DialHook { return next }
func (failHGet) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "hget" {
			return errors.New("simulated read failure")
		}
		return next(ctx, cmd)
	}
}
func (failHGet) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// when the record cannot be read, the stale copy the caller saw is never acted on
func TestUnreadableRecordIsNeverActedOnFromAStaleCopy(t *testing.T) {
	for name, seenPhase := range map[string]string{"started": PhaseStarted, "cancelling": PhaseCancelling, "confirmed": PhaseConfirmed} {
		k := successfulKTMB()
		confirm := &fakeConfirm{}
		term, mr := newTermWith(t, k, &fakeReporter{}, confirm)
		_ = mr
		rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		rc.AddHook(failHGet{})
		term.store = NewConfirmStore(rc)
		seen := Confirmation{RunId: "run", BookingNo: "B-1", TicketNo: "T-1", Phase: seenPhase}
		term.advance(context.Background(), terminationID(t), seen)
		if k.refundCalls != 0 || confirm.calls != 0 {
			t.Fatalf("%s: an unreadable record must not be acted on: cancels=%d reports=%d", name, k.refundCalls, confirm.calls)
		}
		// the lease is released so the next sweep can try again
		if _, ok, _ := term.store.Acquire(context.Background(), terminationID(t)); !ok {
			t.Fatalf("%s: the lease must be released", name)
		}
	}
}

// a record that has vanished (STATE loss) is not resurrected from the stale copy either
func TestMissingRecordIsNeverActedOnFromAStaleCopy(t *testing.T) {
	k := successfulKTMB()
	confirm := &fakeConfirm{}
	term, _ := newTermWith(t, k, &fakeReporter{}, confirm)
	seen := Confirmation{RunId: "run", BookingNo: "B-1", TicketNo: "T-1", Phase: PhaseCancelling}
	term.advance(context.Background(), terminationID(t), seen) // nothing was ever stored
	if k.refundCalls != 0 || confirm.calls != 0 {
		t.Fatalf("cancels=%d reports=%d", k.refundCalls, confirm.calls)
	}
}
