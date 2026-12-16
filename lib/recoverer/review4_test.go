package recoverer

import (
	"context"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

func recoveringBooking() *zinc.BookingRes {
	st := "Recovering"
	return &zinc.BookingRes{Principal: zinc.BookingPrincipalRes{Status: &st}}
}

// (1) an item of an older attempt that carries a PROVEN ticket is completed
// against that attempt, not dropped
func TestStaleItemWithProvenTicketIsCompletedAgainstItsOwnAttempt(t *testing.T) {
	stub := &zincStub{t: t, bookingBody: recoveringBooking(),
		machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, "99999999-2222-4333-8444-555555555555")}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	c.printTicket = printer(map[string]string{"KTMB-K1": livePDF})
	dto := recoverDto()
	dto.AttemptId = attemptA
	dto.BookingNo, dto.TicketNo = "KTMB-K1", "T-1"

	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(stub.completed) != 1 || len(stub.attemptIds) != 1 || stub.attemptIds[0] != attemptA {
		t.Fatalf("must complete once with attemptId=A: %v %v", stub.completed, stub.attemptIds)
	}
	if len(stub.recycled)+len(stub.parked)+len(stub.duplicated) != 0 {
		t.Fatal("nothing else may move")
	}
}

// ...while a stale item WITHOUT a proven ticket is still dropped
func TestStaleItemWithoutTicketStillDropped(t *testing.T) {
	stub := &zincStub{t: t, bookingBody: recoveringBooking(),
		machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, "99999999-2222-4333-8444-555555555555")}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	dto := recoverDto()
	dto.AttemptId = attemptA
	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(stub.completed)+len(stub.parked)+len(stub.recycled)+len(stub.duplicated)+len(stub.recovering) != 0 {
		t.Fatal("must drop without any write")
	}
}

// (2) manual-intervention and duplicate carry the attempt; stale is dropped
func TestManualAndDuplicateCarryAttemptAndDropWhenStale(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	ctx := context.Background()
	if err := c.markManualIntervention(ctx, testBookingId, attemptA, "Recovering"); err != nil {
		t.Fatal(err)
	}
	if err := c.markDuplicate(ctx, testBookingId, attemptA); err != nil {
		t.Fatal(err)
	}
	if len(stub.gotAttempt) != 2 || stub.gotAttempt[0] != attemptA || stub.gotAttempt[1] != attemptA {
		t.Fatalf("attemptId must ride on both: %v", stub.gotAttempt)
	}
	// wallet sends none
	stub.gotAttempt = nil
	_ = c.markManualIntervention(ctx, testBookingId, "", "Recovering")
	if len(stub.gotAttempt) != 1 || stub.gotAttempt[0] != "" {
		t.Fatalf("wallet sends no attempt: %v", stub.gotAttempt)
	}
	// stale: dropped without error
	stub.staleAttempt = true
	if err := c.markDuplicate(ctx, testBookingId, attemptA); err != nil {
		t.Fatalf("stale is dropped: %v", err)
	}
}

// (2) recycle 409 (budget exhausted) for an OLDER attempt must reload the live
// attempt and drop, never fall through to Duplicate
func TestRecycleBudgetExhaustedReloadsAttemptBeforeDuplicate(t *testing.T) {
	stub := &zincStub{t: t, recycleStatus: 409,
		machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, "99999999-2222-4333-8444-555555555555")}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	l := zerolog.Nop()
	if err := c.recycleOrDuplicate(context.Background(), l, testBookingId, true, attemptA); err != nil {
		t.Fatal(err)
	}
	if len(stub.duplicated)+len(stub.parked) != 0 {
		t.Fatalf("a newer attempt must not be marked Duplicate: dup=%v park=%v", stub.duplicated, stub.parked)
	}
	// the same attempt still live: the budget answer is real, Duplicate proceeds carrying it
	stub.machineBody.PaymentAttemptId = uuidOf(t, attemptA)
	if err := c.recycleOrDuplicate(context.Background(), l, testBookingId, true, attemptA); err != nil {
		t.Fatal(err)
	}
	if len(stub.duplicated) != 1 {
		t.Fatalf("want Duplicate for the live attempt: %v", stub.duplicated)
	}
}

// (3) a booking stuck in Buying (paid but never parked) is picked up by the sweep
func TestSweepReconcilesBookingsStuckInBuying(t *testing.T) {
	id := uuid.New()
	status, d, tm, dir := "Buying", "03-07-2026", "13:45:00", "WToJ"
	stuck := zinc.BookingPrincipalRes{Id: id, Status: &status, Date: &d, Time: &tm, Direction: &dir}
	stub := &zincStub{t: t, buyingBody: []zinc.BookingPrincipalRes{stuck},
		bookingBody: &zinc.BookingRes{Principal: stuck}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	withRedis(t, c)
	c.config.QueueName = "recover"
	c.encr = nil
	_ = lib.RecoverDto{}

	if err := c.Sweep(context.Background(), map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	if stub.buyingMinutes != "15" {
		t.Errorf("StuckForMinutes = %q, want the 15 default", stub.buyingMinutes)
	}
	if len(stub.recovering) != 1 || stub.recovering[0] != id.String() {
		t.Fatalf("the stuck Buying booking must be moved to Recovering: %v", stub.recovering)
	}
	if len(stub.parked) != 1 { // departure already passed -> manual intervention, the safe outcome
		t.Fatalf("reconciled to manual intervention: %v", stub.parked)
	}
}
