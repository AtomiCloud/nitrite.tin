package recoverer

import (
	"context"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

const attemptA = "11111111-2222-4333-8444-555555555555"

func withRedis(t *testing.T, c *Client) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	c.stateRedis = &otelredis.OtelRedis{Client: rc}
	return rc
}

// a live unrecorded ticket may only complete a CARD booking when the attempt
// record links that KTMB booking to the attempt; without evidence: manual
func TestFoundUnrecordedLiveTicketNeedsEvidenceForCardAttempt(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	withRedis(t, c)
	c.printTicket = printer(map[string]string{"KTMB-K1": livePDF})
	dto := recoverDto()
	dto.AttemptId = attemptA

	if err := c.resolveFound(context.Background(), zerolog.Nop(), dto, []foundTicket{{BookingNo: "KTMB-K1", TicketNo: "T-1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(stub.completed) != 0 || len(stub.parked) != 1 {
		t.Fatalf("no evidence: must park for manual, not complete: complete=%v park=%v", stub.completed, stub.parked)
	}
}

func TestFoundUnrecordedLiveTicketWithEvidenceCompletesWithAttempt(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	if err := attempt.Save(context.Background(), rc, testBookingId, attemptA, "hold", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := attempt.MarkBooked(context.Background(), rc, testBookingId, attemptA, "KTMB-K1"); err != nil {
		t.Fatal(err)
	}
	c.printTicket = printer(map[string]string{"KTMB-K1": livePDF})
	dto := recoverDto()
	dto.AttemptId = attemptA

	if err := c.resolveFound(context.Background(), zerolog.Nop(), dto, []foundTicket{{BookingNo: "KTMB-K1", TicketNo: "T-1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(stub.completed) != 1 || len(stub.attemptIds) != 1 || stub.attemptIds[0] != attemptA {
		t.Fatalf("want one completion carrying the attempt: %v %v", stub.completed, stub.attemptIds)
	}
}

// an earlier attempt A bought K1 but was reverted; B (the current attempt) hits
// the duplicate: K1 is NOT evidence for B
func TestFoundTicketOfEarlierAttemptIsNotCompletedForCurrentAttempt(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	ctx := context.Background()
	_ = attempt.Save(ctx, rc, testBookingId, attemptA, "holdA", time.Now())
	_ = attempt.MarkBooked(ctx, rc, testBookingId, attemptA, "KTMB-K1")
	attemptB := "99999999-2222-4333-8444-555555555555"
	_ = attempt.Save(ctx, rc, testBookingId, attemptB, "holdB", time.Now())
	c.printTicket = printer(map[string]string{"KTMB-K1": livePDF})
	dto := recoverDto()
	dto.AttemptId = attemptB

	if err := c.resolveFound(ctx, zerolog.Nop(), dto, []foundTicket{{BookingNo: "KTMB-K1", TicketNo: "T-1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(stub.completed) != 0 || len(stub.parked) != 1 {
		t.Fatalf("A's ticket must not complete B: complete=%v park=%v", stub.completed, stub.parked)
	}
}

// the queue item was lost and the booking is reconstructed from zinc (no attempt
// on the DTO): the durable store supplies the current attempt
func TestWithAttemptFillsFromDurableStoreAfterLostQueueItem(t *testing.T) {
	c, closeSrv := conflictClient(t, &zincStub{t: t})
	defer closeSrv()
	rc := withRedis(t, c)
	_ = attempt.Save(context.Background(), rc, testBookingId, attemptA, "hold", time.Now())

	got := c.withAttempt(context.Background(), lib.RecoverDto{BookingId: testBookingId})
	if got.AttemptId != attemptA {
		t.Fatalf("attempt = %q, want %q", got.AttemptId, attemptA)
	}
	// a wallet booking has none
	if got := c.withAttempt(context.Background(), lib.RecoverDto{BookingId: "other"}); got.AttemptId != "" {
		t.Errorf("wallet must stay empty, got %q", got.AttemptId)
	}
}

// wallet bookings keep the legacy behaviour
func TestWalletFoundUnrecordedStillCompletesWithoutAttempt(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	c.printTicket = printer(map[string]string{"KTMB-K1": livePDF})
	if err := c.resolveFound(context.Background(), zerolog.Nop(), recoverDto(), []foundTicket{{BookingNo: "KTMB-K1", TicketNo: "T-1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(stub.completed) != 1 {
		t.Fatalf("wallet path must still complete: %v", stub.completed)
	}
}

// uncertain Pay/Complete: never recycled inside the grace window, even when the
// ticket list shows nothing (the timed-out call may still be in flight)
func TestUncertainOutcomeIsNotRecycledInsideGrace(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	c.printTicket = printer(map[string]string{"KTMB-K1": cancelledBody})
	dto := recoverDto()
	dto.Uncertain = true
	dto.UncertainAt = time.Now().Add(-5 * time.Minute).UTC().Format(time.RFC3339)

	if err := c.resolveFound(context.Background(), zerolog.Nop(), dto, []foundTicket{{BookingNo: "KTMB-K1", TicketNo: "T-1"}}, nil); err == nil {
		t.Fatal("must retry later, not resolve")
	}
	if len(stub.recycled) != 0 || len(stub.duplicated) != 0 {
		t.Fatalf("must not recycle or refund: recycle=%v dup=%v", stub.recycled, stub.duplicated)
	}
	// after the grace the normal recycle is allowed again
	dto.UncertainAt = time.Now().Add(-3 * time.Hour).UTC().Format(time.RFC3339)
	if err := c.resolveFound(context.Background(), zerolog.Nop(), dto, []foundTicket{{BookingNo: "KTMB-K1", TicketNo: "T-1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(stub.recycled) != 1 {
		t.Fatalf("after the grace the recycle proceeds: %v", stub.recycled)
	}
}

func TestUncertainHoldRules(t *testing.T) {
	c := &Client{}
	if c.uncertainHold(lib.RecoverDto{}) {
		t.Error("a certain item is never held")
	}
	if !c.uncertainHold(lib.RecoverDto{Uncertain: true, UncertainAt: "garbage"}) {
		t.Error("an unparsable time must hold")
	}
}

// (4) a reconstructed item (lost queue item) keeps the uncertain flag from the store
func TestWithAttemptRestoresUncertainFlag(t *testing.T) {
	c, closeSrv := conflictClient(t, &zincStub{t: t})
	defer closeSrv()
	rc := withRedis(t, c)
	at := time.Now().Add(-2 * time.Minute)
	_ = attempt.Save(context.Background(), rc, testBookingId, attemptA, "hold", time.Now())
	_ = attempt.MarkUncertain(context.Background(), rc, testBookingId, attemptA, at)

	got := c.withAttempt(context.Background(), lib.RecoverDto{BookingId: testBookingId})
	if !got.Uncertain || got.UncertainAt == "" || !c.uncertainHold(got) {
		t.Fatalf("uncertain flag lost: %+v", got)
	}
}

// (5) an item of an older attempt is dropped before ANY zinc write
func TestStaleAttemptItemIsDroppedWithoutZincWrites(t *testing.T) {
	stub := &zincStub{t: t}
	status := "Buying"
	stub.bookingBody = &zinc.BookingRes{Principal: zinc.BookingPrincipalRes{Status: &status}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	attemptB := "99999999-2222-4333-8444-555555555555"
	_ = attempt.Save(context.Background(), rc, testBookingId, attemptA, "hA", time.Now())
	_ = attempt.Save(context.Background(), rc, testBookingId, attemptB, "hB", time.Now()) // B is current
	dto := recoverDto()
	dto.AttemptId = attemptA

	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatalf("a stale item is dropped, not retried: %v", err)
	}
	if len(stub.recycled)+len(stub.completed)+len(stub.parked)+len(stub.duplicated) != 0 {
		t.Fatalf("no zinc write allowed: %v %v %v %v", stub.recycled, stub.completed, stub.parked, stub.duplicated)
	}
}
