package recoverer

import (
	"context"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/rs/zerolog"
)

func uuidOf(t *testing.T, s string) *openapi_types.UUID {
	var u openapi_types.UUID
	if err := u.UnmarshalText([]byte(s)); err != nil {
		t.Fatal(err)
	}
	return &u
}

// reconstruct a lost recovery item (attempt + uncertain) from zinc's machine read
func TestReconstructAttemptAndUncertainFromMachineRead(t *testing.T) {
	yes := true
	stub := &zincStub{t: t, machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, attemptA), PaymentAttemptUncertain: &yes}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()

	got, stale := c.withZincAttempt(context.Background(), lib.RecoverDto{BookingId: testBookingId})
	if stale || got.AttemptId != attemptA || !got.Uncertain || got.UncertainAt == "" || !c.uncertainHold(got) {
		t.Fatalf("stale=%v dto=%+v", stale, got)
	}
}

// the machine read says another attempt is live: the item is stale
func TestMachineReadDifferentAttemptIsStale(t *testing.T) {
	stub := &zincStub{t: t, machineBody: &zinc.BookingPrincipalRes{PaymentAttemptId: uuidOf(t, "99999999-2222-4333-8444-555555555555")}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	dto := recoverDto()
	dto.AttemptId = attemptA
	if _, stale := c.withZincAttempt(context.Background(), dto); !stale {
		t.Fatal("must be stale")
	}
	// the current attempt proceeds
	stub.machineBody.PaymentAttemptId = uuidOf(t, attemptA)
	if _, stale := c.withZincAttempt(context.Background(), dto); stale {
		t.Fatal("the current attempt must proceed")
	}
}

// wallet: no attempt on either side, nothing is sent or changed
func TestWalletMachineReadChangesNothing(t *testing.T) {
	stub := &zincStub{t: t, machineBody: &zinc.BookingPrincipalRes{}}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	got, stale := c.withZincAttempt(context.Background(), recoverDto())
	if stale || got.AttemptId != "" || got.Uncertain {
		t.Fatalf("stale=%v dto=%+v", stale, got)
	}
}

// an older zinc without the machine read must not break recovery
func TestMachineReadMissingIsIgnored(t *testing.T) {
	c, closeSrv := conflictClient(t, &zincStub{t: t})
	defer closeSrv()
	dto := recoverDto()
	dto.AttemptId = attemptA
	got, stale := c.withZincAttempt(context.Background(), dto)
	if stale || got.AttemptId != attemptA {
		t.Fatalf("stale=%v dto=%+v", stale, got)
	}
}

// 409 stale_attempt on recycle: the item is dropped (nil), never refunded or retried
func TestRecycleStaleAttemptDropsItem(t *testing.T) {
	stub := &zincStub{t: t, staleAttempt: true}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	l := zerolog.Nop()
	if err := c.recycleOrDuplicate(context.Background(), l, testBookingId, true, attemptA); err != nil {
		t.Fatalf("a stale attempt is dropped, got %v", err)
	}
	if len(stub.duplicated)+len(stub.parked) != 0 || len(stub.gotAttempt) != 1 || stub.gotAttempt[0] != attemptA {
		t.Fatalf("must send the attempt and move nothing: %v dup=%v park=%v", stub.gotAttempt, stub.duplicated, stub.parked)
	}
}

// the current attempt proceeds and the attempt id is sent; a wallet sends none
func TestRecycleSendsAttemptIdOnlyForCard(t *testing.T) {
	for _, att := range []string{attemptA, ""} {
		stub := &zincStub{t: t}
		c, closeSrv := conflictClient(t, stub)
		l := zerolog.Nop()
		if err := c.recycleOrDuplicate(context.Background(), l, testBookingId, true, att); err != nil {
			t.Fatal(err)
		}
		if len(stub.recycled) != 1 || len(stub.gotAttempt) != 1 || stub.gotAttempt[0] != att {
			t.Errorf("attempt %q: recycled=%v got=%v", att, stub.recycled, stub.gotAttempt)
		}
		closeSrv()
	}
}

func TestMarkRecoveringStaleIsDroppedAndAttemptSent(t *testing.T) {
	stub := &zincStub{t: t, staleAttempt: true}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	err := c.markRecovering(context.Background(), testBookingId, attemptA)
	if err == nil || len(stub.gotAttempt) != 1 || stub.gotAttempt[0] != attemptA {
		t.Fatalf("err=%v got=%v", err, stub.gotAttempt)
	}
}

func TestCompleteStaleAttemptKeepsTheProvenTicket(t *testing.T) {
	stub := &zincStub{t: t, staleAttempt: true}
	c, closeSrv := conflictClient(t, stub)
	defer closeSrv()
	c.printTicket = printer(map[string]string{"KTMB-K1": livePDF})
	if err := c.forceComplete(context.Background(), testBookingId, "KTMB-K1", "T-1", attemptA); err == nil {
		t.Fatal("a stale complete of a PROVEN ticket must not be consumed: the item has to be requeued")
	}
	if len(stub.completed) != 0 {
		t.Fatalf("nothing completed: %v", stub.completed)
	}
	_ = time.Now
}
