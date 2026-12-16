package buyer

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/system/config"
)

func (w *world) intents() int64 {
	n, _ := w.rc.ZCard(context.Background(), payintent.DefaultQueue).Result()
	return n
}

// the seat is durably recorded the moment the hold is claimed, before the first
// zinc call: a hard drain that closes Redis while zinc is stuck cannot lose it
func TestHoldGuardIsWrittenBeforeTheFirstZincCall(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.getDelay = 300 * time.Millisecond
	var atZinc int64 = -1
	w.onEvent = func(e string) {
		if e == "reserve-start" {
			atZinc = w.pending()
		}
	}
	c := w.client(config.BuyerConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_ = c.handleHold(ctx, dto())
	if atZinc != 1 {
		t.Fatalf("the guard record must exist when the first zinc call starts, saw %d", atZinc)
	}
}

// if the buyer never gets to clean up (hard drain, crash), the drain releases the
// guarded seat once the lease has passed
func TestOrphanedHoldGuardIsReleasedByTheDrainAfterTheLease(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	c.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
	released := 0
	c.releaseFn = func(context.Context, string, string) error { released++; return nil }
	c.drainPendingReleases(context.Background())
	if released != 0 || w.pending() != 1 {
		t.Fatalf("a guard inside its lease must be left alone: released=%d pending=%d", released, w.pending())
	}
	w.advance(holdGuardLease + time.Second)
	c.drainPendingReleases(context.Background())
	if released != 1 || w.pending() != 0 {
		t.Fatalf("an orphaned guard must be released after the lease: released=%d pending=%d", released, w.pending())
	}
}

// the cleanup's own record takes over from the guard: one record, never two
func TestCleanupSupersedesTheGuardWithItsOwnRecord(t *testing.T) {
	w := newWorld(t)
	w.cancelStatus = false
	c := w.client(config.BuyerConfig{})
	ctx, _ := c.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
	if w.pending() != 1 {
		t.Fatalf("guard missing: %d", w.pending())
	}
	c.cleanupSeat(ctx, "test", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"})
	if w.pending() != 1 {
		t.Fatalf("want exactly the cleanup's own record, got %d", w.pending())
	}
	// a confirmed release leaves nothing at all
	w2 := newWorld(t)
	c2 := w2.client(config.BuyerConfig{})
	ctx2, _ := c2.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
	c2.cleanupSeat(ctx2, "test", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"})
	if w2.pending() != 0 {
		t.Fatalf("confirmed release must clear guard and record, got %d", w2.pending())
	}
}

// the guard is gone, and the pay intent exists, when KTMB Pay starts: a drain
// can no longer cancel the seat that is being paid for
func TestPayIntentWrittenAndGuardDroppedBeforePay(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	var intentsAtPay, pendingAtPay int64 = -1, -1
	w.onEvent = func(e string) {
		if strings.HasPrefix(e, "ktmb:UpdatePayment") {
			intentsAtPay, pendingAtPay = w.intents(), w.pending()
		}
	}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	if err := c.handleHold(context.Background(), dto()); err != nil {
		t.Fatal(err)
	}
	if intentsAtPay != 1 || pendingAtPay != 0 {
		t.Fatalf("at Pay: want 1 intent and no guard, got intents=%d pending=%d", intentsAtPay, pendingAtPay)
	}
	if _, ok, _ := payintent.At(context.Background(), w.rc, id("01"), attempt01); !ok {
		t.Error("the Pay-began marker must be kept for a reconstructed recovery item")
	}
}

// outcomes: intent removed once handled; withdrawn (with its marker) when Pay provably moved nothing
func TestPayIntentLifecycleByOutcome(t *testing.T) {
	cases := []struct {
		mode       string
		wantMarker bool
	}{
		{"http500", true}, // uncertain: parked, outbox cleared, marker kept
		{"refuse", true},  // KTMB answered status=false without a revert pattern: uncertain too
	}
	for _, tc := range cases {
		w := newWorld(t)
		w.queue = []string{id("01")}
		w.payMode = tc.mode
		c := w.client(config.BuyerConfig{ParkRetries: 1})
		if err := c.handleHold(context.Background(), dto()); err != nil {
			t.Fatal(err)
		}
		if w.intents() != 0 {
			t.Errorf("%s: a parked outcome must clear the outbox entry, got %d", tc.mode, w.intents())
		}
		_, ok, _ := payintent.At(context.Background(), w.rc, id("01"), "")
		if ok != tc.wantMarker {
			t.Errorf("%s: marker present=%v want %v", tc.mode, ok, tc.wantMarker)
		}
	}
}

func TestPayIntentWithdrawnWhenKtmbRefusesPayWithARevertablePattern(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.payMode = "refuse"
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	c.buyer.revertPatterns = []string{"m"} // the fake KTMB's message
	if err := c.handleHold(context.Background(), dto()); err != nil {
		t.Fatal(err)
	}
	if w.intents() != 0 {
		t.Errorf("want the outbox entry withdrawn, got %d", w.intents())
	}
	if _, ok, _ := payintent.At(context.Background(), w.rc, id("01"), ""); ok {
		t.Error("a Pay that moved no money must not leave an uncertain marker")
	}
	if w.cancels() != 1 || w.count("revert:01") != 1 {
		t.Errorf("want release + revert: %s", w.log())
	}
}

// the process is cut off after Pay: Redis fails every write the buyer still tries
// (park push, outbox clear), the intent survives, and a later drain promotes it
// as an uncertain record dated from when Pay began
func TestCutOffAfterPayLeavesAnIntentTheDrainPromotes(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	w.payMode = "http500"
	w.onEvent = func(e string) {
		if strings.HasPrefix(e, "ktmb:UpdatePayment") {
			w.mr.SetError("READONLY simulated drain close")
		}
	}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	started := w.now()
	_ = c.handleHold(context.Background(), dto())
	w.mr.SetError("")
	if w.intents() != 1 {
		t.Fatalf("the intent must survive a cut-off buyer, got %d", w.intents())
	}
	if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 0 {
		t.Fatalf("nothing could be parked, got %d", n)
	}

	c.drainPayIntents(context.Background()) // still inside the lease
	if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 0 {
		t.Fatal("must wait for the lease")
	}
	w.advance(payIntentLease + time.Second)
	c.drainPayIntents(context.Background())
	raw, _ := w.rc.LRange(context.Background(), "recover", 0, -1).Result()
	if len(raw) != 1 || w.intents() != 0 {
		t.Fatalf("want one promoted record and an empty outbox: records=%d intents=%d", len(raw), w.intents())
	}
	var env otelredis.OtelRedisMessage
	if err := json.Unmarshal([]byte(raw[0]), &env); err != nil {
		t.Fatal(err)
	}
	var enc string
	if err := json.Unmarshal(mustJSON(env.Message), &enc); err != nil {
		t.Fatal(err)
	}
	rec, err := c.recoverEncr.DecryptAny(enc)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Uncertain || rec.AttemptId != attempt01 || rec.BookingId != id("01") || rec.BookingNo != "" {
		t.Errorf("promoted record = %+v", rec)
	}
	if at, _ := time.Parse(time.RFC3339, rec.UncertainAt); at.Before(started.Add(-time.Second)) || at.After(started.Add(time.Minute)) {
		t.Errorf("UncertainAt must be when Pay began, got %s (started %s)", rec.UncertainAt, started)
	}
	var _ lib.RecoverDto = rec
}

// a pay intent that cannot be written means no Pay at all
func TestPayIsNotAttemptedWhenTheIntentCannotBeWritten(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.onEvent = func(e string) {
		if e == "ktmb:UpdatePassenger:bd1" {
			w.mr.SetError("READONLY simulated")
		}
	}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	_ = c.handleHold(context.Background(), dto())
	w.mr.SetError("")
	if w.count("ktmb:UpdatePayment") != 0 {
		t.Fatalf("must not pay without a durable record: %s", w.log())
	}
}

func TestRetryBackoffCtxStopsWhenTheDrainBudgetIsSpent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	start := time.Now()
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	old := baseDelay
	baseDelay = 5 * time.Second
	defer func() { baseDelay = old }()
	err := retryBackoffCtx(ctx, 5, func(int) error { calls++; return context.DeadlineExceeded })
	if err == nil || calls != 1 || time.Since(start) > time.Second {
		t.Fatalf("must stop at once once ctx ends: calls=%d err=%v after %s", calls, err, time.Since(start))
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
