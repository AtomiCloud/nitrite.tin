package recoverer

import (
	"context"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/rs/zerolog"
)

func pendingBooking() *zinc.BookingRes {
	st := "Pending"
	return &zinc.BookingRes{Principal: zinc.BookingPrincipalRes{Status: &st}}
}

func noWrites(t *testing.T, stub *zincStub) {
	t.Helper()
	if n := len(stub.completed) + len(stub.parked) + len(stub.recycled) + len(stub.duplicated) + len(stub.recovering); n != 0 {
		t.Fatalf("no zinc write may happen: completed=%v parked=%v recycled=%v dup=%v recovering=%v",
			stub.completed, stub.parked, stub.recycled, stub.duplicated, stub.recovering)
	}
}

// a duplicated or delayed item for a booking that is back in Pending must not park it
func TestItemForAPendingBookingWithoutATicketIsDropped(t *testing.T) {
	stub := &zincStub{t: t, bookingBody: pendingBooking()}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	dto := recoverDto()
	dto.AttemptId = attemptA
	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	noWrites(t, stub)
}

// an uncertain item still needs a human on a Pending booking, unless the recoverer itself just recycled it
func TestUncertainItemForAPendingBookingOnlyDroppedAfterOurRecycle(t *testing.T) {
	stub := &zincStub{t: t, bookingBody: pendingBooking()}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	withRedis(t, c)
	dto := recoverDto()
	dto.Uncertain, dto.UncertainAt = true, time.Now().UTC().Format(time.RFC3339)

	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(stub.parked) != 1 {
		t.Fatalf("an uncertain outcome nobody recycled must go to a human: %v", stub.parked)
	}

	stub.parked = nil
	c.markRecycled(context.Background(), testBookingId, "")
	dto.UncertainAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339) // Pay began before the recycle
	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	noWrites(t, stub)
}

// a proven ticket on a Pending booking is never silently dropped
func TestProvenTicketOnAPendingBookingStillGoesToAHuman(t *testing.T) {
	stub := &zincStub{t: t, bookingBody: pendingBooking()}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	withRedis(t, c)
	c.markRecycled(context.Background(), testBookingId, "")
	dto := recoverDto()
	dto.BookingNo, dto.TicketNo = "KTMB-K1", "T-1"
	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(stub.parked) != 1 {
		t.Fatalf("want manual intervention: %v", stub.parked)
	}
}

// a recycle records itself per attempt, and leaves the pay marker alone (a newer
// attempt's marker must survive it)
func TestRecycleRecordsItselfPerAttemptAndKeepsThePayMarker(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	ctx := context.Background()
	if err := payintent.Begin(ctx, rc, payintent.DefaultQueue, "m", testBookingId, "", time.Now(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := c.recycleOrDuplicate(ctx, zerolog.Nop(), testBookingId, true, attemptA); err != nil {
		t.Fatal(err)
	}
	a1 := recoverDto()
	a1.AttemptId = attemptA
	a2 := recoverDto()
	a2.AttemptId = "99999999-2222-4333-8444-555555555555"
	if len(stub.recycled) != 1 || !c.wasRecycled(ctx, a1) || c.wasRecycled(ctx, a2) {
		t.Fatalf("only attempt A is consumed: recycled=%v A=%v B=%v", stub.recycled, c.wasRecycled(ctx, a1), c.wasRecycled(ctx, a2))
	}
	if _, ok, _ := payintent.At(ctx, rc, testBookingId, ""); !ok {
		t.Error("a recycle must not delete a pay marker that may belong to a newer attempt")
	}
}

// a recovery item rebuilt from zinc (lost queue item) still holds off recycling for a
// WALLET booking: the buyer's pay marker, written before Pay, carries the uncertainty
func TestReconstructedItemKeepsUncertaintyFromThePayMarker(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	ctx := context.Background()
	began := time.Now().Add(-10 * time.Minute)
	if err := payintent.Begin(ctx, rc, payintent.DefaultQueue, "m", testBookingId, "", began, time.Minute); err != nil {
		t.Fatal(err)
	}
	got := c.withAttempt(ctx, recoverDto())
	if !got.Uncertain || !c.uncertainHold(got) {
		t.Fatalf("must hold: %+v", got)
	}
	at, _ := time.Parse(time.RFC3339, got.UncertainAt)
	if d := at.Sub(began); d < -2*time.Second || d > 2*time.Second {
		t.Errorf("UncertainAt must be when Pay began (%s), got %s", began, got.UncertainAt)
	}
	// past the grace the hold lifts
	if err := payintent.Begin(ctx, rc, payintent.DefaultQueue, "m", testBookingId, "", time.Now().Add(-2*time.Hour), time.Minute); err != nil {
		t.Fatal(err)
	}
	if c.uncertainHold(c.withAttempt(ctx, recoverDto())) {
		t.Error("the grace has passed: the hold must lift")
	}
}

// zinc reports uncertain but not since when: the first sighting is stored and the
// grace runs from it, instead of restarting at every sweep
func TestZincOnlyUncertaintyGraceDoesNotRestartEveryPass(t *testing.T) {
	yes := true
	stub := &zincStub{t: t, machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, attemptA), PaymentAttemptUncertain: &yes}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	ctx := context.Background()
	first, _ := c.withZincAttempt(ctx, recoverDto())
	// the sighting is old by the next pass
	old := time.Now().Add(-3 * time.Hour).UTC()
	if err := rc.Set(ctx, "paying:"+testBookingId+":"+attemptA, old.Format(time.RFC3339), time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	second, _ := c.withZincAttempt(ctx, recoverDto())
	if first.UncertainAt == "" || second.UncertainAt != old.Format(time.RFC3339) {
		t.Fatalf("second pass must reuse the stored sighting: first=%q second=%q", first.UncertainAt, second.UncertainAt)
	}
	if c.uncertainHold(second) {
		t.Error("three hours after the first sighting the grace has passed")
	}
}
