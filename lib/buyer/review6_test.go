package buyer

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/reserver"
	"github.com/AtomiCloud/nitrite.tin/lib/walletlow"
	"github.com/AtomiCloud/nitrite.tin/system/config"
)

// ---- 1. no tokens or passport numbers in logs ----

func TestRedactMessagesKeepsWordsAndMasksIdentifiers(t *testing.T) {
	got := lib.RedactMessages([]string{"Duplicated passport number for onward trip : E1234567X.", "Booking K12345 failed, retry in 5 s", "plain words"})
	want := []string{"Duplicated passport number for onward trip : [redacted].", "Booking [redacted] failed, retry in 5 s", "plain words"}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestReserveLogCarriesNoTokens(t *testing.T) {
	w := newWorld(t)
	var buf bytes.Buffer
	w.logBuf = &buf
	c := w.client(config.BuyerConfig{})
	c.logReserve(context.Background(), reserver.ReserveDto{UserData: "SECRET-USER-TOKEN", BookingData: "SECRET-BOOKING-TOKEN", Direction: "JToW", Date: "2027-01-01", Time: "08:30:00"})
	if out := buf.String(); strings.Contains(out, "SECRET") || !strings.Contains(out, "holdId") {
		t.Fatalf("log must carry the hold id and no tokens: %s", out)
	}
}

func TestDuplicatePassportMessageNeverReachesLogsOrErrors(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.passengerOK = false
	w.passengerMsg = "Duplicated passport number for onward trip : E1234567X."
	var buf bytes.Buffer
	w.logBuf = &buf
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	c.buyer.conflictPatterns = []string{"duplicated passport"}
	if err := w.buy(c, context.Background()); err != nil {
		t.Fatal(err)
	}
	if out := buf.String(); strings.Contains(out, "E1234567X") {
		t.Fatalf("the passport number leaked into the logs: %s", out)
	}
	if w.count("recovering:01") != 1 {
		t.Errorf("the conflict must still park the booking: %s", w.log())
	}
	for _, e := range []error{&ConflictError{Messages: []string{w.passengerMsg}}, &RevertError{Messages: []string{w.passengerMsg}}} {
		if strings.Contains(e.Error(), "E1234567X") {
			t.Errorf("%T leaks the passport in Error(): %s", e, e)
		}
	}
}

// ---- 2. a drain-claimed guard must never be paid for ----

// the reviewer's case: the buy outlives the lease, the drain claims the guard and
// starts the cancel; the buyer must not carry on to Pay
func TestPayIsNotAttemptedOnceTheDrainClaimedTheGuard(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	released := 0
	w.onEvent = func(e string) {
		if e == "ktmb:UpdatePassenger:bd1" {
			w.advance(holdGuardLease + time.Second) // the buy was slow: the lease expired
			c.drainPendingReleases(context.Background())
			released++
		}
	}
	if err := c.handleHold(context.Background(), dto()); err != nil {
		t.Fatal(err)
	}
	if released != 1 || w.count("ktmb:UpdatePayment") != 0 {
		t.Fatalf("a claimed guard means no Pay: %s", w.log())
	}
	if w.intents() != 0 {
		t.Errorf("the pay intent must be withdrawn, got %d", w.intents())
	}
}

// a live buyer keeps its guard from ever falling due
func TestHeartbeatKeepsALiveGuardFromTheDrain(t *testing.T) {
	old := guardHeartbeat
	guardHeartbeat = 10 * time.Millisecond
	defer func() { guardHeartbeat = old }()
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	released := 0
	c.releaseFn = func(context.Context, string, string) error { released++; return nil }
	ctx, stop := c.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
	defer stop()
	for i := 0; i < 20; i++ { // ten minutes pass, well past the first lease
		w.advance(30 * time.Second)
		time.Sleep(30 * time.Millisecond) // a few heartbeats per step
	}
	c.drainPendingReleases(context.Background())
	if released != 0 {
		t.Fatal("the drain must not claim a guard whose buyer is alive")
	}
	if err := c.dropGuard(ctx, true); err != nil {
		t.Fatalf("the live buyer may drop its guard for Pay: %v", err)
	}
	if w.pending() != 0 {
		t.Errorf("guard must be gone, got %d", w.pending())
	}
}

// ---- 7. a dry run must not report the KTMB wallet low ----

func TestDryRunFenceDoesNotRaiseWalletLow(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	c.buyer.payEnabled = false
	for i := 0; i < 3; i++ { // steady dry-run traffic
		if err := c.buy(context.Background(), "JToW", "2027-01-01", "08:30:00", "ud", "bd", ""); err != nil {
			t.Fatal(err)
		}
	}
	if w.mr.Exists(walletlow.Key) {
		t.Fatal("Pay was never sent: the wallet must not be flagged low")
	}
	if w.count("ktmb:UpdatePayment") != 0 || w.cancels() != 3 || w.count("revert:01") != 3 {
		t.Errorf("the dry run must still release and revert: %s", w.log())
	}
}

// ...while a real KTMB refusal still does
func TestRealPayRefusalStillRaisesWalletLow(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.payMode = "refuse"
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	c.buyer.revertPatterns = []string{"m"}
	if err := c.buy(context.Background(), "JToW", "2027-01-01", "08:30:00", "ud", "bd", ""); err != nil {
		t.Fatal(err)
	}
	if !w.mr.Exists(walletlow.Key) {
		t.Fatal("a revertable KTMB Pay refusal must raise the wallet-low flag")
	}
}
