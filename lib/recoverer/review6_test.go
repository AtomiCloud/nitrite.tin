package recoverer

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/rs/zerolog"
)

// jsonEnc is an identity "encryptor" (JSON) for tests
type jsonEnc struct{}

func (jsonEnc) Encrypt(s string) (string, error) { return s, nil }
func (jsonEnc) Decrypt(s string) (string, error) { return s, nil }
func (jsonEnc) EncryptAny(o lib.RecoverDto) (string, error) {
	b, err := json.Marshal(o)
	return string(b), err
}
func (jsonEnc) DecryptAny(s string) (lib.RecoverDto, error) {
	var o lib.RecoverDto
	err := json.Unmarshal([]byte(s), &o)
	return o, err
}

// ---- 3. a replacement attempt starting between the read and POST Recovering ----

func TestProvenTicketSurvivesAReplacementAttemptStartingMidProcessing(t *testing.T) {
	st := "Buying"
	stub := &zincStub{t: t, staleRecoveringOnly: true,
		bookingBody: &zinc.BookingRes{Principal: zinc.BookingPrincipalRes{Status: &st}}}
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
		t.Fatalf("the paid ticket must be delivered against its own attempt: %v %v", stub.completed, stub.attemptIds)
	}
	// without a proven ticket the item is still just dropped
	stub.completed, stub.attemptIds = nil, nil
	dto.BookingNo, dto.TicketNo = "", ""
	if err := c.ProcessItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	noWrites(t, stub)
}

// ---- 4. recycle history is per attempt ----

// A1 recycled; A2 then ended uncertain and returned to Pending through a separate
// revert: A1's marker must not swallow A2's recovery item
func TestRecycleOfOneAttemptDoesNotSuppressALaterAttemptsItem(t *testing.T) {
	stub := &zincStub{t: t, bookingBody: pendingBooking()}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	withRedis(t, c)
	ctx := context.Background()
	a1, a2 := attemptA, "99999999-2222-4333-8444-555555555555"
	c.markRecycled(ctx, testBookingId, a1)
	dto := recoverDto()
	dto.AttemptId = a2
	dto.Uncertain, dto.UncertainAt = true, time.Now().UTC().Format(time.RFC3339)
	if err := c.ProcessItem(ctx, dto); err != nil {
		t.Fatal(err)
	}
	if len(stub.parked) != 1 {
		t.Fatalf("A2's uncertain item must reach a human: %v", stub.parked)
	}
	stub.parked = nil
	dto.AttemptId = a1
	if err := c.ProcessItem(ctx, dto); err != nil {
		t.Fatal(err)
	}
	noWrites(t, stub) // A1's own duplicate is still consumed
}

// wallet: a Pay that began AFTER the recycle is a new episode
func TestWalletItemsAreConsumedOnlyByARecycleAfterTheirPay(t *testing.T) {
	c := &Client{}
	withRedis(t, c)
	l := zerolog.Nop()
	c.logger = &l
	ctx := context.Background()
	c.markRecycled(ctx, testBookingId, "")
	before := recoverDto()
	before.Uncertain, before.UncertainAt = true, time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	after := before
	after.UncertainAt = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	if !c.wasRecycled(ctx, before) || c.wasRecycled(ctx, after) {
		t.Fatalf("before=%v after=%v", c.wasRecycled(ctx, before), c.wasRecycled(ctx, after))
	}
}

// ---- 5. Redis loss must not let a definitive scan miss recycle early ----

func TestReconstructedItemWithNoRedisEvidenceHoldsFromFirstSighting(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	ctx := context.Background()
	dto := recoverDto()
	dto.AttemptId, dto.Reconstructed = attemptA, true

	got := c.assumeUncertainIfReconstructed(ctx, dto) // Redis was wiped: no record, no marker
	if !got.Uncertain || !c.uncertainHold(got) {
		t.Fatalf("must hold: %+v", got)
	}
	// the grace runs from the FIRST sighting, not from every pass
	old := time.Now().Add(-3 * time.Hour).UTC()
	if err := rc.Set(ctx, "paying:"+testBookingId, old.Format(time.RFC3339), time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	if again := c.assumeUncertainIfReconstructed(ctx, dto); c.uncertainHold(c.withAttempt(ctx, again)) {
		t.Error("three hours after the first sighting the hold must lift")
	}
}

func TestReconstructedCardItemWithAnIntactAttemptRecordIsCertain(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	ctx := context.Background()
	_ = attempt.Save(ctx, rc, testBookingId, attemptA, "hold", time.Now())
	dto := recoverDto()
	dto.AttemptId, dto.Reconstructed = attemptA, true
	if got := c.assumeUncertainIfReconstructed(ctx, dto); got.Uncertain {
		t.Fatal("the attempt record exists and no Pay marker was left: the buyer never reached Pay")
	}
	// a Pay marker means it did
	_ = payintent.Begin(ctx, rc, payintent.DefaultQueue, "m", testBookingId, time.Now(), time.Minute)
	if got := c.assumeUncertainIfReconstructed(ctx, dto); !got.Uncertain {
		t.Fatal("a pay marker means Pay may have run")
	}
	// a wallet item can never prove it
	w := recoverDto()
	w.Reconstructed = true
	_ = payintent.Clean(ctx, rc, payintent.DefaultQueue, "", testBookingId)
	if got := c.assumeUncertainIfReconstructed(ctx, w); !got.Uncertain {
		t.Fatal("a wallet item has no attempt record to prove anything")
	}
}

func TestZincUncertainAtIsUsedAndTheEarlierTimeWins(t *testing.T) {
	zt := time.Now().Add(-20 * time.Minute).UTC().Truncate(time.Second)
	stub := &zincStub{t: t, machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, attemptA), PaymentAttemptUncertainAt: &zt}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	got, _ := c.withZincAttempt(context.Background(), recoverDto())
	if !got.Uncertain || got.UncertainAt != zt.Format(time.RFC3339) {
		t.Fatalf("zinc's time must be used: %+v", got)
	}
	dto := recoverDto()
	dto.Uncertain, dto.UncertainAt = true, time.Now().Add(-5*time.Minute).UTC().Format(time.RFC3339)
	if got, _ := c.withZincAttempt(context.Background(), dto); got.UncertainAt != zt.Format(time.RFC3339) {
		t.Errorf("the earlier time wins: %s", got.UncertainAt)
	}
}

// ---- 6. waiting out the grace is not a failure ----

func TestUncertainWaitDoesNotSpendTheAttemptBudget(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	rc := withRedis(t, c)
	c.encr = jsonEnc{}
	c.config.QueueName = "recover"
	c.config.MaxAttempts = 3
	ctx := context.Background()
	dto := recoverDto()
	dto.Attempts = 2 // one failure from manual intervention

	wait := &uncertainWaitError{since: "2026-12-16T00:00:00Z"}
	for i := 0; i < 10; i++ { // ten drain cycles inside the grace
		c.requeueAfter(ctx, dto, wait, "x")
		raw, _ := rc.RPop(ctx, "recover").Result()
		var env otelredis.OtelRedisMessage
		if err := json.Unmarshal([]byte(raw), &env); err != nil {
			t.Fatal(err)
		}
		next, err := c.encr.DecryptAny(env.Message.(string))
		if err != nil {
			t.Fatal(err)
		}
		if next.Attempts != 2 {
			t.Fatalf("cycle %d: waiting spent an attempt: %d", i, next.Attempts)
		}
		dto = next
	}
	if len(stub.parked) != 0 {
		t.Fatalf("waiting must never park the booking: %v", stub.parked)
	}
	// a real failure still counts and still escalates
	c.requeueAfter(ctx, dto, http.ErrAbortHandler, "x")
	if len(stub.parked) != 1 {
		t.Fatalf("a real failure at the cap parks for a human: %v", stub.parked)
	}
}

// ---- 8. manual intervention carries the status the decision was made in ----

func TestManualInterventionSendsExpectedStatusAndDropsOnMismatch(t *testing.T) {
	stub := &zincStub{t: t}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	ctx := context.Background()
	if err := c.markManualIntervention(ctx, testBookingId, attemptA, "Recovering"); err != nil {
		t.Fatal(err)
	}
	if len(stub.expectedStatus) != 1 || stub.expectedStatus[0] != "Recovering" {
		t.Fatalf("expectedStatus must ride on the POST: %v", stub.expectedStatus)
	}
	// zinc refuses: the booking moved on (a concurrent recycle). Dropped, not retried, not an error.
	for _, status := range []int{http.StatusBadRequest, http.StatusConflict} {
		stub.manualStatus, stub.parked = status, nil
		if err := c.markManualIntervention(ctx, testBookingId, attemptA, "Recovering"); err != nil {
			t.Fatalf("%d: a status mismatch drops the item: %v", status, err)
		}
		if len(stub.parked) != 0 {
			t.Fatalf("%d: nothing may be parked", status)
		}
	}
	// an unrelated failure is still an error (retried)
	stub.manualStatus = http.StatusInternalServerError
	if err := c.markManualIntervention(ctx, testBookingId, attemptA, "Recovering"); err == nil {
		t.Fatal("a 500 must be retried")
	}
}

func TestProcessItemParksWithTheStatusItRead(t *testing.T) {
	st, no := "Recovering", "KTMB-X"
	stub := &zincStub{t: t, bookingBody: &zinc.BookingRes{Principal: zinc.BookingPrincipalRes{Status: &st, BookingNo: &no}}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	if err := c.ProcessItem(context.Background(), recoverDto()); err != nil {
		t.Fatal(err)
	}
	if len(stub.expectedStatus) != 1 || stub.expectedStatus[0] != "Recovering" {
		t.Fatalf("want expectedStatus=Recovering: %v", stub.expectedStatus)
	}
}
