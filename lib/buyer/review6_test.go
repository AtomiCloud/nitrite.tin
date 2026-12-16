package buyer

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/reserver"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/AtomiCloud/nitrite.tin/lib/walletlow"
	"github.com/AtomiCloud/nitrite.tin/system/config"
)

// ---- 1. no tokens or passport numbers in logs ----

func TestSafelogNeverEchoesThePayload(t *testing.T) {
	msg := "Duplicated passport number for onward trip : E1234567X. Name: TAN AH KOW"
	for _, got := range append(safelog.Messages([]string{msg}), safelog.Text(msg), safelog.Body([]byte(msg))) {
		if strings.Contains(got, "E1234567X") || strings.Contains(got, "TAN") || strings.Contains(got, "passport") {
			t.Errorf("fingerprint leaks the payload: %q", got)
		}
		if !strings.Contains(got, "len=") || !strings.Contains(got, "sha256=") {
			t.Errorf("fingerprint must carry length and hash: %q", got)
		}
	}
	if safelog.Text("a") == safelog.Text("b") {
		t.Error("different payloads must fingerprint differently")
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
	w.passengerMsg = "Duplicated passport number for onward trip : E1234567X. TAN AH KOW"
	var buf bytes.Buffer
	w.logBuf = &buf
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	c.buyer.conflictPatterns = []string{"duplicated passport"}
	if err := w.buy(c, context.Background()); err != nil {
		t.Fatal(err)
	}
	if out := buf.String(); strings.Contains(out, "E1234567X") || strings.Contains(out, "TAN AH KOW") {
		t.Fatalf("the passport number leaked into the logs: %s", out)
	}
	if w.count("recovering:01") != 1 {
		t.Errorf("the conflict must still park the booking: %s", w.log())
	}
	for _, e := range []error{&ConflictError{Messages: []string{w.passengerMsg}}, &RevertError{Messages: []string{w.passengerMsg}}} {
		if strings.Contains(e.Error(), "E1234567X") || strings.Contains(e.Error(), "TAN AH KOW") {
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

// ---- review round 2, #6: ownership is an explicit claim, never a clock comparison ----

// a drainer whose clock runs ahead claims a guard "early": the claim must stay
// visible as a claim. The buyer must neither refresh it nor drop it for Pay, however
// the scores compare with its own clock.
func TestSkewedDrainerClockCannotMakeAClaimedGuardLookLive(t *testing.T) {
	for _, skew := range []time.Duration{time.Hour, 3 * holdGuardLease, 61 * time.Second} {
		w := newWorld(t)
		buyer := w.client(config.BuyerConfig{})
		drainer := w.client(config.BuyerConfig{})
		drainer.nowFn = func() time.Time { return w.now().Add(skew) }
		inCancel, unblock := make(chan struct{}), make(chan struct{})
		drainer.releaseFn = func(context.Context, string, string) error {
			close(inCancel)
			<-unblock // the Cancel is in flight
			return nil
		}
		ctx, stop := buyer.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
		g := ctx.Value(guardKey{}).(*seatGuard)

		done := make(chan struct{})
		go func() { drainer.drainPendingReleases(context.Background()); close(done) }()
		if skew >= holdGuardLease { // due by the drainer's clock: it claims
			<-inCancel
			if ok, _ := buyer.refreshGuard(context.Background(), g); ok {
				t.Errorf("skew %s: a claimed guard must not be refreshed", skew)
			}
			if err := buyer.dropGuard(ctx, true); err == nil {
				t.Errorf("skew %s: a claimed guard must not be dropped for Pay", skew)
			}
		}
		close(unblock)
		<-done
		stop()
		if skew < holdGuardLease {
			// not due even by the drainer's clock: nothing was claimed, the buyer still owns it
			if err := buyer.dropGuard(ctx, true); err != nil {
				t.Errorf("skew %s: an unclaimed guard is the buyer's own: %v", skew, err)
			}
		}
	}
}

// ownership is a POSITIVE token: written with the guard, revoked by the drain's claim
func TestOwnershipTokenIsWrittenWithTheGuardAndRevokedByTheClaim(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	c.releaseFn = func(context.Context, string, string) error { return nil }
	ctx, _ := c.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
	g := ctx.Value(guardKey{}).(*seatGuard)
	if got, _ := w.rc.HGet(context.Background(), c.ownersKey(), g.member).Result(); got != g.owner || got == "" {
		t.Fatalf("the owner token must be recorded with the guard: %q vs %q", got, g.owner)
	}
	w.advance(holdGuardLease + time.Second)
	started, block, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.releaseFn = func(context.Context, string, string) error { close(started); <-block; return nil }
	go func() { c.drainPendingReleases(context.Background()); close(done) }()
	<-started
	if n, _ := w.rc.HExists(context.Background(), c.ownersKey(), g.member).Result(); n {
		t.Fatal("the drain's claim must revoke the buyer's token")
	}
	close(block)
	<-done
	if n, _ := w.rc.HExists(context.Background(), c.ownersKey(), g.member).Result(); n {
		t.Fatal("a finished record leaves no token behind")
	}
}

// every way a half of the guard/ownership pair can go missing means: do not pay
func TestPayIsRefusedWhenAnyHalfOfTheGuardPairIsMissing(t *testing.T) {
	losses := map[string]func(w *world, c *Client, g *seatGuard){
		"owners hash lost":  func(w *world, c *Client, g *seatGuard) { w.rc.Del(context.Background(), c.ownersKey()) },
		"owner token lost":  func(w *world, c *Client, g *seatGuard) { w.rc.HDel(context.Background(), c.ownersKey(), g.member) },
		"guard member lost": func(w *world, c *Client, g *seatGuard) { w.rc.ZRem(context.Background(), c.pendingQueue(), g.member) },
		"owner replaced": func(w *world, c *Client, g *seatGuard) {
			w.rc.HSet(context.Background(), c.ownersKey(), g.member, "someone-else")
		},
	}
	for name, lose := range losses {
		w := newWorld(t)
		c := w.client(config.BuyerConfig{})
		ctx, stop := c.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
		g := ctx.Value(guardKey{}).(*seatGuard)
		lose(w, c, g)
		if err := c.dropGuard(ctx, true); err == nil {
			t.Errorf("%s: the Pay gate must stay shut", name)
		}
		if ok, _ := c.refreshGuard(context.Background(), g); ok {
			t.Errorf("%s: a guard that lost its token must not be refreshed", name)
		}
		stop()
	}
	// an unwritable owner token never reaches Pay
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.onEvent = func(e string) {
		if e == "reserve:01" {
			w.mr.SetError("READONLY simulated")
		}
	}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	_ = c.handleHold(context.Background(), dto())
	w.mr.SetError("")
	if w.count("ktmb:UpdatePayment") != 0 {
		t.Errorf("no Pay without a durable owner and intent: %s", w.log())
	}
}

// ---- round 3: explicit NoPay evidence ----

func noPayOf(t *testing.T, w *world) (bool, bool) {
	t.Helper()
	rec, ok, err := attempt.Get(context.Background(), w.rc, id("01"), "")
	if err != nil {
		t.Fatal(err)
	}
	return rec.NoPay, ok
}

func TestNoPayIsRecordedOnlyWhenPayProvablyNeverRan(t *testing.T) {
	cases := []struct {
		name  string
		setup func(w *world, c *Client)
		want  bool
	}{
		{"BookStart refused (pre-pay)", func(w *world, c *Client) { w.bookStartOK = false }, true},
		{"SetPassenger refused (pre-pay)", func(w *world, c *Client) { w.passengerOK = false }, true},
		{"KTMB refused Pay with a revertable answer", func(w *world, c *Client) { w.payMode = "refuse"; c.buyer.revertPatterns = []string{"m"} }, true},
		{"Pay outcome uncertain", func(w *world, c *Client) { w.payMode = "http500" }, false},
		{"Pay refused with an unknown answer (uncertain)", func(w *world, c *Client) { w.payMode = "refuse" }, false},
		{"Pay succeeded", func(w *world, c *Client) {}, false},
	}
	for _, tc := range cases {
		w := newWorld(t)
		w.queue = []string{id("01")}
		w.attempts[id("01")] = attempt01
		c := w.client(config.BuyerConfig{ParkRetries: 1})
		tc.setup(w, c)
		if err := c.handleHold(context.Background(), dto()); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got, ok := noPayOf(t, w); !ok || got != tc.want {
			t.Errorf("%s: NoPay=%v (record present=%v), want %v", tc.name, got, ok, tc.want)
		}
	}
}

// round 4 #2: a failed INITIAL guard write fails closed for Pay
func TestFailedGuardWriteNeverReachesPay(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	w.mr.SetError("READONLY simulated") // every write fails: the guard ZADD included
	ctx, stop := c.guardSeat(context.Background(), ktmbTokens{"ud", "bd"})
	w.mr.SetError("")
	defer stop()
	if err := c.dropGuard(ctx, true); err == nil {
		t.Fatal("no guard could be written: the Pay gate must stay shut")
	}
	// end to end: the buy never pays when the guard ZADD fails
	w2 := newWorld(t)
	w2.queue = []string{id("01")}
	w2.onEvent = func(e string) {
		if e == "reserve:01" {
			w2.mr.SetError("READONLY simulated")
		}
	}
	c2 := w2.client(config.BuyerConfig{ParkRetries: 1})
	_ = c2.handleHold(context.Background(), dto())
	w2.mr.SetError("")
	if w2.count("ktmb:UpdatePayment") != 0 {
		t.Fatalf("no Pay without a guard: %s", w2.log())
	}
}
