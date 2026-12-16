package terminator

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/alicebob/miniredis/v2"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// fakeConfirm answers the cancellation report with a scripted sequence of statuses
type fakeConfirm struct {
	statuses []int // consumed in order; the last repeats; empty = 200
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
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
}

func newTermWith(t *testing.T, k *fakeRefundClient, reporter *fakeReporter, confirm *fakeConfirm) (*Terminator, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	store := NewConfirmStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	logger := zerolog.Nop()
	term := NewTerminator(k, &fakeTermSession{}, reporter, confirm, store, &logger, config.EnricherConfig{Email: "e", Password: "p"})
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

// a KTMB refusal is NOT a cancellation: nothing is reported or recorded
func TestKTMBRefusalReportsNoCancellation(t *testing.T) {
	k := successfulKTMB()
	k.refund = ktmbFalse()
	term, confirm := newTerm(t, k, &fakeReporter{})
	if err := term.Terminate(context.Background(), termination(t)); err == nil {
		t.Fatal("a KTMB refusal is an error")
	}
	if confirm.calls != 0 || pendingCount(t, term) != 0 {
		t.Fatalf("no cancellation to report: calls=%d pending=%d", confirm.calls, pendingCount(t, term))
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

// KTMB confirmed but the confirmation cannot be recorded: alert + error, never a silent success
func TestUnrecordableConfirmationIsAnError(t *testing.T) {
	recordAttempts, recordBackoff = 2, time.Millisecond
	k := successfulKTMB()
	term, mr := newTermWith(t, k, &fakeReporter{}, &fakeConfirm{})
	k.onRefund = func() { mr.SetError("READONLY simulated") } // the store dies after the cancel
	if err := term.Terminate(context.Background(), termination(t)); err == nil {
		t.Fatal("an unrecorded cancellation must not look like success")
	}
	mr.SetError("")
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
	a, _ := term.store.Record(ctx, terminationID(t), "run-a", time.Now())
	b, _ := term.store.Record(ctx, terminationID(t), "run-b", time.Now())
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
	term := NewTerminator(successfulKTMB(), &fakeTermSession{}, &fakeReporter{}, h, store, &logger, config.EnricherConfig{})
	if _, err := store.Record(context.Background(), terminationID(t), "run-1", time.Now()); err != nil {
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
