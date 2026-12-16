package buyer

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/reserver"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/shutdown"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// jsonEnc is an identity "encryptor" (JSON) for tests
type jsonEnc[T any] struct{}

func (jsonEnc[T]) Encrypt(s string) (string, error) { return s, nil }
func (jsonEnc[T]) Decrypt(s string) (string, error) { return s, nil }
func (jsonEnc[T]) EncryptAny(o T) (string, error) {
	b, err := json.Marshal(o)
	return string(b), err
}
func (jsonEnc[T]) DecryptAny(s string) (T, error) {
	var o T
	err := json.Unmarshal([]byte(s), &o)
	return o, err
}

func id(n string) string { return "aaaaaaaa-0000-4000-8000-0000000000" + n }

// world is a fake zinc + fake KTMB + in-memory redis around a buyer Client.
// Nothing here touches real KTMB, zinc or money.
type world struct {
	t  *testing.T
	mu sync.Mutex

	// zinc
	queue      []string       // booking ids in queue order
	buying     map[string]int // booking id -> buying status (default 200)
	codes      map[string]string
	stale      bool              // guarded POSTs answer 409 stale_attempt
	gotAttempt []string          // attemptId query of each guarded POST
	attempts   map[string]string // booking id -> paymentAttemptId returned by buying (card only)
	skip       map[string]bool
	repeat     bool          // keep returning failed bookings (zinc NotSent bug)
	getDelay   time.Duration // GET reserve answers after this long
	getStatus  int           // when set, GET reserve answers this status
	onEvent    func(string)

	// ktmb
	bookStartOK  bool
	passengerOK  bool
	payMode      string // "ok" | "http500" | "refuse"
	cancelStatus bool   // KTMB Cancel answers HTTP 200 with this status

	passengerMsg string        // KTMB message of a refused SetPassenger (default "m")
	logBuf       *bytes.Buffer // when set, the client logs here
	events       []string
	clock        time.Time
	mr           *miniredis.Miniredis
	rc           *redis.Client
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, buying: map[string]int{}, codes: map[string]string{}, attempts: map[string]string{}, skip: map[string]bool{},
		bookStartOK: true, passengerOK: true, payMode: "ok", cancelStatus: true, clock: time.Now()}
	w.mr = miniredis.RunT(t)
	w.rc = redis.NewClient(&redis.Options{Addr: w.mr.Addr()})
	return w
}

func (w *world) rec(e string) {
	w.mu.Lock()
	w.events = append(w.events, e)
	cb := w.onEvent
	w.mu.Unlock()
	if cb != nil {
		cb(e)
	}
}

func (w *world) log() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.Join(w.events, ",")
}

func (w *world) count(prefix string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, e := range w.events {
		if strings.HasPrefix(e, prefix) {
			n++
		}
	}
	return n
}

func (w *world) now() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.clock
}

func (w *world) advance(d time.Duration) {
	w.mu.Lock()
	w.clock = w.clock.Add(d)
	w.mu.Unlock()
}

func short(s string) string { return s[len(s)-2:] }

// staleGuard records the attemptId query of a guarded POST and, when the world
// is set stale, answers 409 stale_attempt (reporting true)
func (w *world) staleGuard(rw http.ResponseWriter, r *http.Request) bool {
	w.mu.Lock()
	w.gotAttempt = append(w.gotAttempt, r.URL.Query().Get("attemptId"))
	stale := w.stale
	w.mu.Unlock()
	if !stale {
		return false
	}
	w.rec("stale-refused")
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(http.StatusConflict)
	_, _ = rw.Write([]byte(`{"data":{"code":"stale_attempt"}}`))
	return true
}

func (w *world) zincHandler() http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		last := p[strings.LastIndex(p, "/")+1:]
		switch {
		case r.Method == http.MethodGet && strings.Contains(p, "/Booking/reserve/"):
			if w.getDelay > 0 {
				w.rec("reserve-start")
				select {
				case <-time.After(w.getDelay):
				case <-r.Context().Done():
					return
				}
			}
			w.mu.Lock()
			var pick string
			ex := map[string]bool{}
			for _, e := range r.URL.Query()["exclude"] {
				ex[e] = true
			}
			for _, q := range w.queue {
				if ex[q] || (w.skip[q] && !w.repeat) {
					continue
				}
				pick = q
				break
			}
			gs := w.getStatus
			w.mu.Unlock()
			if gs != 0 {
				rw.WriteHeader(gs)
				return
			}
			if pick == "" {
				w.rec("reserve:none")
				rw.WriteHeader(http.StatusNotFound)
				return
			}
			w.rec("reserve:" + short(pick))
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]any{"id": pick, "passenger": map[string]any{
				"fullName": "A B", "gender": "M", "passportExpiry": "2030-01-02", "passportNumber": "X1"}})
		case r.Method == http.MethodPost && strings.Contains(p, "/Booking/buying/"):
			w.mu.Lock()
			st := w.buying[last]
			if st == 0 {
				st = 200
			}
			code := w.codes[last]
			if code == "" {
				switch st {
				case 402:
					code = "card_declined"
				case 409:
					code = "card_auth_unknown"
				}
			}
			if st != 200 {
				w.skip[last] = true // declined card is Invalid / open charge: zinc stops offering it
			}
			w.mu.Unlock()
			w.rec("buying:" + short(last) + "=" + http.StatusText(st))
			rw.Header().Set("Content-Type", "application/json")
			rw.WriteHeader(st)
			if st == 200 {
				var attempt any
				w.mu.Lock()
				if a := w.attempts[last]; a != "" {
					attempt = a
				}
				w.mu.Unlock()
				_ = json.NewEncoder(rw).Encode(map[string]any{"id": last, "paymentAttemptId": attempt})
				return
			}
			_ = json.NewEncoder(rw).Encode(map[string]any{"type": "x", "data": map[string]any{"code": code}})
		case r.Method == http.MethodPost && (strings.Contains(p, "/Booking/machine/revert/") || strings.Contains(p, "/Booking/recovering/")) && w.staleGuard(rw, r):
			// 409 stale_attempt answered by staleGuard
		case r.Method == http.MethodPost && strings.Contains(p, "/Booking/machine/revert/"):
			w.rec("revert:" + short(last) + ":force=" + r.URL.Query().Get("force"))
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.Contains(p, "/Booking/recovering/"):
			w.rec("recovering:" + short(last))
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{}`))
		default:
			w.t.Errorf("unexpected zinc call %s %s", r.Method, p)
			rw.WriteHeader(http.StatusNotFound)
		}
	})
}

func (w *world) ktmbHandler() http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var body struct {
			BookingData string `json:"bookingData"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		step := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		w.rec("ktmb:" + step + ":" + body.BookingData)
		rw.Header().Set("Content-Type", "application/json")
		out := func(status bool, data any) {
			msg := "m"
			if step == "UpdatePassenger" && w.passengerMsg != "" {
				msg = w.passengerMsg
			}
			_ = json.NewEncoder(rw).Encode(map[string]any{"status": status, "messages": []string{msg}, "data": data})
		}
		switch step {
		case "GetBookingForUpdate":
			out(w.bookStartOK, map[string]any{"bookingData": "bd1", "userData": "ud1", "passengers": []any{map[string]any{"passengerData": "pd"}}})
		case "UpdatePassenger":
			out(w.passengerOK, map[string]any{"bookingData": "bd2", "userData": "ud2", "paymentAmount": 10})
		case "UpdatePayment":
			switch w.payMode {
			case "hang":
				<-r.Context().Done() // KTMB never answers: the buy is stuck inside Pay
				return
			case "http500":
				rw.WriteHeader(http.StatusInternalServerError)
			case "refuse":
				out(false, map[string]any{})
			default:
				out(true, map[string]any{"bookingData": "bd3"})
			}
		case "Cancel":
			out(w.cancelStatus, nil)
		default:
			out(false, nil)
		}
	})
}

func (w *world) client(cfg config.BuyerConfig) *Client {
	w.t.Helper()
	zs := httptest.NewServer(w.zincHandler())
	ks := httptest.NewServer(w.ktmbHandler())
	w.t.Cleanup(zs.Close)
	w.t.Cleanup(ks.Close)
	zc, err := zinc.NewClient(zs.URL)
	if err != nil {
		w.t.Fatal(err)
	}
	l := zerolog.Nop()
	if w.logBuf != nil {
		l = zerolog.New(w.logBuf)
	}
	k := ktmb.New(context.Background(), ks.URL, ks.URL, "sig", &l, nil, ktmb.WarmConfig{})
	b := NewBuyer(k, &l, "+10000000000", 0, nil, nil, true)
	c := &Client{
		buyer:        &b,
		zinc:         zc,
		logger:       &l,
		mainRedis:    &otelredis.OtelRedis{Client: w.rc},
		buyerCfg:     cfg,
		recovererCfg: config.RecovererConfig{QueueName: "recover"},
		recoverEncr:  jsonEnc[lib.RecoverDto]{},
		encr:         jsonEnc[reserver.ReserveDto]{},
		nowFn:        w.now,
		pendEncr:     jsonEnc[PendingRelease]{},
	}
	return c
}

func (w *world) offer(c *Client, ctx context.Context, reservedAt string) (zinc.BookingPrincipalRes, bool, error) {
	return c.offerSeat(ctx, w.now(), reservedAt, "JToW", "2027-01-01", "08:30:00", "ud", "bd")
}

func (w *world) cancels() int { return w.count("ktmb:Cancel") }

func (w *world) pending() int64 {
	n, _ := w.rc.ZCard(context.Background(), "buyer-pending-release").Result()
	return n
}

func TestOfferWalletBookingBuysFirstTry(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	data, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
	if err != nil || !ok || data.Id.String() != id("01") {
		t.Fatalf("got ok=%v err=%v id=%v", ok, err, data.Id)
	}
	if w.cancels() != 0 {
		t.Errorf("seat must not be released: %s", w.log())
	}
}

func TestOfferDeclinedHandsSeatToNextBooking(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	data, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
	if err != nil || !ok || data.Id.String() != id("02") {
		t.Fatalf("seat must go to booking 02, got ok=%v err=%v id=%v", ok, err, data.Id)
	}
	if want := "reserve:01,buying:01=Payment Required,reserve:02,buying:02=OK"; w.log() != want {
		t.Errorf("events = %s, want %s", w.log(), want)
	}
}

func TestOfferStaleAndUnknownHandOffToo(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{{409, "card_auth_unknown"}, {409, "stale"}} {
		w := newWorld(t)
		w.queue = []string{id("01"), id("02")}
		w.buying[id("01")] = tc.status
		w.codes[id("01")] = tc.code
		_, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
		if err != nil || !ok {
			t.Errorf("%d %s: want hand-off, got ok=%v err=%v", tc.status, tc.code, ok, err)
		}
	}
}

// only the three exact status+code pairs hand off; anything else releases
func TestOfferUnrelatedRefusalsNeverHandOff(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{{409, "something_else"}, {402, "card_auth_unknown"}, {409, "card_declined"}, {402, ""}, {400, "card_declined"}, {500, ""}, {404, ""}} {
		w := newWorld(t)
		w.queue = []string{id("01"), id("02")}
		w.buying[id("01")] = tc.status
		w.codes[id("01")] = tc.code
		if tc.code == "" {
			w.codes[id("01")] = "-"
		}
		_, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
		if err != nil || ok {
			t.Fatalf("%d %q: want released, got ok=%v err=%v", tc.status, tc.code, ok, err)
		}
		if w.cancels() != 1 || strings.Contains(w.log(), "reserve:02") {
			t.Errorf("%d %q: must release and not hand off: %s", tc.status, tc.code, w.log())
		}
	}
}

func TestOfferThreeOffersExhaustedReleases(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02"), id("03"), id("04")}
	w.buying[id("01")], w.buying[id("02")], w.buying[id("03")] = 402, 409, 402
	_, ok, err := w.offer(w.client(config.BuyerConfig{MaxCardOffersPerSeat: 3}), context.Background(), "")
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if strings.Contains(w.log(), "04") || w.cancels() != 1 {
		t.Errorf("a 4th offer or no release: %s", w.log())
	}
}

// the budget is re-checked right before the re-offer's buying call: a slow next
// lookup that crosses the budget must NOT be followed by a second POST
func TestOfferBudgetRecheckedBeforeEveryReoffer(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	w.onEvent = func(e string) {
		if e == "reserve:02" {
			w.advance(31 * time.Second) // the lookup of booking 02 was slow
		}
	}
	_, ok, err := w.offer(w.client(config.BuyerConfig{CardOfferBudgetSeconds: 30}), context.Background(), "")
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if strings.Contains(w.log(), "buying:02") || w.cancels() != 1 {
		t.Errorf("booking 02 must not be authorised after the budget: %s", w.log())
	}
}

func TestOfferBudgetSpentAfterDeclineReleases(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	w.onEvent = func(e string) {
		if strings.HasPrefix(e, "buying:01") {
			w.advance(31 * time.Second)
		}
	}
	_, ok, _ := w.offer(w.client(config.BuyerConfig{CardOfferBudgetSeconds: 30}), context.Background(), "")
	if ok || strings.Contains(w.log(), "reserve:02") || w.cancels() != 1 {
		t.Errorf("must release with no further offer: %s", w.log())
	}
}

// a zinc call that hangs is cut by its own deadline and the seat is released
func TestOfferZincCallHasADeadline(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.getDelay = 5 * time.Second
	start := time.Now()
	_, ok, err := w.offer(w.client(config.BuyerConfig{ZincCallTimeoutSeconds: 1}), context.Background(), "")
	if ok || err == nil {
		t.Fatalf("want a timeout error, got ok=%v err=%v", ok, err)
	}
	if time.Since(start) > 3*time.Second {
		t.Errorf("the call was not cut by its deadline (%v)", time.Since(start))
	}
	if w.cancels() != 1 {
		t.Errorf("seat must be released after a zinc timeout: %s", w.log())
	}
}

// zinc errors and SIGTERM-style cancellation must not lose the popped hold
func TestOfferEveryErrorPathReleasesTheSeat(t *testing.T) {
	t.Run("zinc 500 on lookup", func(t *testing.T) {
		w := newWorld(t)
		w.getStatus = 500
		_, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
		if ok || err == nil || w.cancels() != 1 {
			t.Errorf("ok=%v err=%v %s", ok, err, w.log())
		}
	})
	t.Run("cancelled context still releases", func(t *testing.T) {
		w := newWorld(t)
		w.queue = []string{id("01")}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, ok, err := w.offer(w.client(config.BuyerConfig{}), ctx, "")
		if ok || err == nil || w.cancels() != 1 {
			t.Errorf("a cancelled buy must still release the seat: ok=%v err=%v %s", ok, err, w.log())
		}
	})
	t.Run("no booking", func(t *testing.T) {
		w := newWorld(t)
		_, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
		if ok || err != nil || w.cancels() != 1 {
			t.Errorf("ok=%v err=%v %s", ok, err, w.log())
		}
	})
}

// KTMB answering Cancel with HTTP 200 + status=false means the seat is STILL
// held: it is not "released", it becomes a durable pending release that is
// retried until KTMB confirms
func TestKtmbCancelStatusFalseBecomesDurablePendingRelease(t *testing.T) {
	w := newWorld(t)
	w.cancelStatus = false
	c := w.client(config.BuyerConfig{})
	if c.cleanupSeat(context.Background(), "test", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"}) {
		t.Fatal("an unconfirmed cancel must not count as released")
	}
	if n := w.pending(); n != 1 {
		t.Fatalf("want 1 durable pending release, got %d", n)
	}
	// still inside its lease: the drain leaves it to its owner
	c.drainPendingReleases(context.Background())
	if w.cancels() != 1 {
		t.Fatalf("a leased record must not be retried yet: %s", w.log())
	}
	// lease over, KTMB still refuses: stays queued with an attempt counted
	w.advance(61 * time.Second)
	c.drainPendingReleases(context.Background())
	if n := w.pending(); n != 1 {
		t.Fatalf("an unconfirmed retry must stay queued, got %d", n)
	}
	// KTMB recovers: the retry is confirmed and the record is gone
	w.cancelStatus = true
	w.advance(2 * time.Hour)
	c.drainPendingReleases(context.Background())
	if n := w.pending(); n != 0 {
		t.Fatalf("a confirmed retry must clear the record, got %d", n)
	}
}

// SIGTERM drain exhausted: the context is dead and KTMB unreachable; the
// record is still persisted for the next start
func TestCleanupPersistsPendingReleaseWhenKtmbCannotBeReached(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	c.releaseFn = func(context.Context, string, string) error { return context.DeadlineExceeded }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if c.cleanupSeat(ctx, "shutdown", ktmbTokens{"ud2", "bd2"}, ktmbTokens{"ud", "bd"}) {
		t.Fatal("must not report released")
	}
	if n := w.pending(); n != 1 {
		t.Fatalf("want a durable record, got %d", n)
	}
}

func TestOfferUnknownNeverReusesSeatForSameBooking(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.buying[id("01")] = 409
	_, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
	if err != nil || ok || w.count("buying:01") != 1 || w.cancels() != 1 {
		t.Errorf("ok=%v err=%v %s", ok, err, w.log())
	}
}

// zinc NotSent voids the charge but leaves the booking pickable: tin never
// re-offers it, and releases instead of looping
func TestOfferRepeatBookingFromZincIsNotRetried(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.buying[id("01")] = 409
	w.repeat = true
	_, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
	if err != nil || ok || w.count("buying:01") != 1 || w.cancels() != 1 {
		t.Errorf("ok=%v err=%v %s", ok, err, w.log())
	}
}

func TestOfferStaleSeatNotReofferedToCard(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	old := w.now().Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	_, ok, err := w.offer(w.client(config.BuyerConfig{MaxSeatAgeForCardSeconds: 120}), context.Background(), old)
	if err != nil || ok || strings.Contains(w.log(), "reserve:02") || w.cancels() != 1 {
		t.Errorf("ok=%v err=%v %s", ok, err, w.log())
	}
}

func TestOfferFreshSeatWithReservedAtStillHandsOff(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	fresh := w.now().Add(-10 * time.Second).UTC().Format(time.RFC3339)
	_, ok, err := w.offer(w.client(config.BuyerConfig{MaxSeatAgeForCardSeconds: 120}), context.Background(), fresh)
	if err != nil || !ok {
		t.Fatalf("want handoff, got ok=%v err=%v", ok, err)
	}
}

func TestOfferPassesEveryOfferedIdAsRepeatedExclude(t *testing.T) {
	var got []string
	var mu sync.Mutex
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	zs := w.zincHandler()
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			mu.Lock()
			got = append(got, strings.Join(r.URL.Query()["exclude"], "|"))
			mu.Unlock()
		}
		zs.ServeHTTP(rw, r)
	}))
	defer srv.Close()
	c := w.client(config.BuyerConfig{PassOfferedIds: true})
	c.zinc, _ = zinc.NewClient(srv.URL)
	if _, ok, err := w.offer(c, context.Background(), ""); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if len(got) != 2 || got[0] != "" || got[1] != id("01") {
		t.Errorf("exclude params per lookup = %q", got)
	}
}

// ---- the full buy() path: failures around the KTMB purchase ----

func (w *world) buy(c *Client, ctx context.Context) error {
	return c.buy(ctx, "JToW", "2027-01-01", "08:30:00", "ud", "bd", "")
}

func TestBuyBookStartFailureReleasesAndRecyclesBooking(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.bookStartOK = false
	if err := w.buy(w.client(config.BuyerConfig{}), context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.cancels() != 1 || w.count("revert:01:force=true") != 1 || w.count("ktmb:UpdatePayment") != 0 {
		t.Errorf("want release + revert and no payment: %s", w.log())
	}
}

func TestBuySetPassengerFailureReleasesWithLatestTokens(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.passengerOK = false
	if err := w.buy(w.client(config.BuyerConfig{}), context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.count("ktmb:Cancel:bd1") != 1 && w.count("ktmb:Cancel:bd2") != 1 {
		t.Errorf("must cancel with the latest KTMB tokens: %s", w.log())
	}
	if w.count("ktmb:UpdatePayment") != 0 || w.count("revert:01") != 1 {
		t.Errorf("no payment, one revert: %s", w.log())
	}
}

func TestBuyCancelledBeforePaymentReleasesTheSeat(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	c := w.client(config.BuyerConfig{})
	ctx, cancel := context.WithCancel(context.Background())
	w.onEvent = func(e string) {
		if strings.HasPrefix(e, "ktmb:GetBookingForUpdate") {
			cancel() // SIGTERM drain exhausted mid-buy
		}
	}
	c.buyer.sleepBuffer = 1
	if err := w.buy(c, ctx); err != nil {
		t.Fatal(err)
	}
	if w.count("ktmb:UpdatePayment") != 0 || w.cancels() != 1 {
		t.Errorf("cancelled before Pay: must release and never pay: %s", w.log())
	}
}

// Pay outcome unknown: never release (the seat may be paid for); park for reconciliation
func TestBuyUncertainPayParksAndNeverReleases(t *testing.T) {
	for _, mode := range []string{"http500", "refuse"} {
		w := newWorld(t)
		w.queue = []string{id("01")}
		w.payMode = mode
		if err := w.buy(w.client(config.BuyerConfig{ParkRetries: 1}), context.Background()); err != nil {
			t.Fatal(err)
		}
		if w.cancels() != 0 {
			t.Errorf("%s: an uncertain Pay must NOT release: %s", mode, w.log())
		}
		if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 1 || w.count("recovering:01") != 1 {
			t.Errorf("%s: want one recover record and a Recovering transition (queued=%d): %s", mode, n, w.log())
		}
	}
}

// ---- duplicate delivery ----

func dto() reserver.ReserveDto {
	return reserver.ReserveDto{UserData: "ud", BookingData: "bd", Direction: "JToW", Date: "2027-01-01", Time: "08:30:00"}
}

func TestDuplicateHoldDeliveryReachesBuyOnce(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	c := w.client(config.BuyerConfig{})
	// first delivery buys (stops at KTMB BookStart failing, which is enough to count a Buy attempt)
	w.bookStartOK = false
	if err := c.handleHold(context.Background(), dto()); err != nil {
		t.Fatal(err)
	}
	first := w.count("ktmb:GetBookingForUpdate")
	// the lost-LPUSH-reply duplicate, even routed to a DIFFERENT booking
	if err := c.handleHold(context.Background(), dto()); err != nil {
		t.Fatal(err)
	}
	if got := w.count("ktmb:GetBookingForUpdate"); got != first || first != 1 {
		t.Errorf("KTMB Buy attempts = %d then %d, want exactly 1: %s", first, got, w.log())
	}
	if v, _ := w.rc.Get(context.Background(), holdKeyPrefix+holdID("bd")).Result(); v != holdDone {
		t.Errorf("claim must end in the terminal state, got %q", v)
	}
}

func TestDuplicateHoldAcrossWorkersConcurrent(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02"), id("03"), id("04")}
	w.bookStartOK = false
	clients := []*Client{w.client(config.BuyerConfig{}), w.client(config.BuyerConfig{}), w.client(config.BuyerConfig{}), w.client(config.BuyerConfig{})}
	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			_ = c.handleHold(context.Background(), dto())
		}(c)
	}
	wg.Wait()
	if n := w.count("ktmb:GetBookingForUpdate"); n != 1 {
		t.Errorf("4 concurrent deliveries must reach KTMB Buy once, got %d: %s", n, w.log())
	}
}

func TestSeatAge(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	if a, ok := seatAge("2026-12-14T09:59:30Z", now); !ok || a != 30*time.Second {
		t.Errorf("got %v %v", a, ok)
	}
	for _, bad := range []string{"", "nope"} {
		if _, ok := seatAge(bad, now); ok {
			t.Errorf("%q must not parse", bad)
		}
	}
}

// zinc NotSent leaves the declined booking pickable; with exclude the next
// eligible booking is still reached instead of releasing
func TestOfferExcludeReachesNextBookingEvenIfZincKeepsFailedOnesPickable(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 409
	w.repeat = true
	data, ok, err := w.offer(w.client(config.BuyerConfig{PassOfferedIds: true}), context.Background(), "")
	if err != nil || !ok || data.Id.String() != id("02") {
		t.Fatalf("want booking 02, got ok=%v err=%v id=%v: %s", ok, err, data.Id, w.log())
	}
}

func TestExcludeIdsCappedAtTwenty(t *testing.T) {
	ids := make([]string, 25)
	for i := range ids {
		ids[i] = id("00")[:30] + string(rune('a'+i%26)) + "xxxxx"
	}
	req, _ := http.NewRequest(http.MethodGet, "http://z/x", nil)
	_ = excludeIds(ids)(context.Background(), req)
	if n := len(req.URL.Query()["exclude"]); n != 20 {
		t.Errorf("sent %d exclude params, want 20", n)
	}
}

// with the flag off tin sends no exclude params (old zinc)
func TestOfferSendsNoExcludeWhenFlagOff(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	var seen int
	zs := w.zincHandler()
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		seen += len(r.URL.Query()["exclude"])
		zs.ServeHTTP(rw, r)
	}))
	defer srv.Close()
	c := w.client(config.BuyerConfig{})
	c.zinc, _ = zinc.NewClient(srv.URL)
	if _, ok, err := w.offer(c, context.Background(), ""); err != nil || !ok || seen != 0 {
		t.Fatalf("ok=%v err=%v exclude params=%d", ok, err, seen)
	}
}

const attempt01 = "11111111-2222-4333-8444-555555555555"

// the attempt id zinc returns at buying follows the booking the seat ends up with
func TestOfferCarriesPaymentAttemptIdOfTheBookingThatGetsTheSeat(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01"), id("02")}
	w.buying[id("01")] = 402
	w.attempts[id("02")] = attempt01
	data, ok, err := w.offer(w.client(config.BuyerConfig{}), context.Background(), "")
	if err != nil || !ok || data.PaymentAttemptId == nil || data.PaymentAttemptId.String() != attempt01 {
		t.Fatalf("ok=%v err=%v attempt=%v", ok, err, data.PaymentAttemptId)
	}
	// wallet booking: no attempt
	w2 := newWorld(t)
	w2.queue = []string{id("01")}
	data, ok, _ = w2.offer(w2.client(config.BuyerConfig{}), context.Background(), "")
	if !ok || data.PaymentAttemptId != nil {
		t.Errorf("wallet must carry no attempt id, got %v", data.PaymentAttemptId)
	}
}

// an uncertain Pay parks the card booking with its attempt id so the recoverer can complete it
func TestParkedRecordKeepsAttemptId(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	w.payMode = "http500"
	if err := w.buy(w.client(config.BuyerConfig{ParkRetries: 1}), context.Background()); err != nil {
		t.Fatal(err)
	}
	raw, err := w.rc.LRange(context.Background(), "recover", 0, -1).Result()
	if err != nil || len(raw) != 1 || !strings.Contains(raw[0], attempt01) {
		t.Fatalf("recover record must carry the attempt id: %v %v", raw, err)
	}
}

// (a) the pending record is written BEFORE the cancel is attempted, so a drain
// that closes Redis mid-cancel cannot lose it; it is removed only on confirmation
func TestCleanupWritesPendingRecordBeforeCancelAndClearsOnConfirm(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	var seenAtCancel int64 = -1
	c.releaseFn = func(context.Context, string, string) error {
		seenAtCancel = w.pending()
		return nil
	}
	if !c.cleanupSeat(context.Background(), "test", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"}) {
		t.Fatal("want confirmed release")
	}
	if seenAtCancel != 1 {
		t.Errorf("record must exist when the cancel starts, saw %d", seenAtCancel)
	}
	if w.pending() != 0 {
		t.Errorf("confirmed release must clear the record, got %d", w.pending())
	}
}

// (a) hard drain: the cancel is cut short by its timeout and the record is still there
func TestCleanupHardDrainKeepsTheRecord(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	c.releaseFn = func(ctx context.Context, _, _ string) error { <-ctx.Done(); return ctx.Err() }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if c.cleanupSeat(ctx, "drain", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"}) {
		t.Fatal("must not report released")
	}
	if w.pending() != 1 {
		t.Fatalf("record must survive, got %d", w.pending())
	}
}

// (e) a record is never deleted before the cancel is confirmed: a drain that is
// cancelled mid-retry leaves it in place
func TestDrainKeepsRecordWhenCancelledMidRetry(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	c.releaseFn = func(context.Context, string, string) error { return context.Canceled }
	c.cleanupSeat(context.Background(), "seed", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"})
	w.advance(2 * time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	c.releaseFn = func(context.Context, string, string) error { cancel(); return context.Canceled }
	c.drainPendingReleases(ctx)
	if w.pending() < 1 {
		t.Fatalf("the record must remain until confirmed, got %d", w.pending())
	}
}

func TestPendingDrainRetriesAfterCrashedOwnerLeaseExpires(t *testing.T) {
	w := newWorld(t)
	c := w.client(config.BuyerConfig{})
	c.releaseFn = func(context.Context, string, string) error { return context.Canceled }
	c.cleanupSeat(context.Background(), "seed", ktmbTokens{"ud", "bd"}, ktmbTokens{"ud", "bd"})
	released := 0
	c.releaseFn = func(context.Context, string, string) error { released++; return nil }
	c.drainPendingReleases(context.Background()) // lease still held by the (crashed) owner
	if released != 0 {
		t.Fatal("must wait for the lease")
	}
	w.advance(61 * time.Second)
	c.drainPendingReleases(context.Background())
	if released != 1 || w.pending() != 0 {
		t.Fatalf("released=%d pending=%d", released, w.pending())
	}
}

// (d) a claim error leaves the seat alone: another worker may own it
func TestClaimErrorNeverCancelsTheSeat(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	c := w.client(config.BuyerConfig{})
	w.mr.Close() // Redis unreachable: ownership cannot be determined
	if err := c.handleHold(context.Background(), dto()); err == nil {
		t.Fatal("want the claim error returned")
	}
	if w.cancels() != 0 || w.count("ktmb:") != 0 || w.count("buying:") != 0 {
		t.Errorf("must neither cancel nor buy: %s", w.log())
	}
}

// (b) a known-paid park survives a cancelled buy context
func TestPaidTicketParkSurvivesCancelledContext(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	ctx, cancel := context.WithCancel(context.Background())
	w.onEvent = func(e string) {
		if strings.HasPrefix(e, "ktmb:UpdatePayment") {
			cancel() // drain exhausted right after Pay
		}
	}
	if err := w.buy(c, ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 1 || w.count("recovering:01") != 1 {
		t.Fatalf("the record must be parked despite the cancelled ctx (queued=%d): %s", n, w.log())
	}
}

// (c) the attempt is persisted durably at Buying with the stable hold id
func TestAttemptPersistedAtBuyingAndParkFlaggedUncertain(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	w.payMode = "http500"
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	if err := w.buy(c, context.Background()); err != nil {
		t.Fatal(err)
	}
	rec, ok, err := attempt.Get(context.Background(), w.rc, id("01"), "")
	if err != nil || !ok || rec.AttemptId != attempt01 || rec.HoldId != holdID("bd") {
		t.Fatalf("attempt record = %+v ok=%v err=%v", rec, ok, err)
	}
	if rec.KtmbBookingNo != "" {
		t.Errorf("no KTMB booking number is known after an uncertain Pay, got %q", rec.KtmbBookingNo)
	}
	raw, _ := w.rc.LRange(context.Background(), "recover", 0, -1).Result()
	if len(raw) != 1 || !strings.Contains(raw[0], `\"uncertain\":true`) {
		t.Errorf("recover record must be flagged uncertain: %v", raw)
	}
}

// runUnderShutdown runs fn inside the REAL shutdown sequence with a tight budget,
// with Redis registered as a closer that snapshots what it still held when it
// closed. The signal arrives once fn is in flight, so the drain is exhausted.
func (w *world) runUnderShutdown(c *Client, fn func(ctx context.Context)) (pendingAtClose int, recoverAtClose int) {
	reg := &shutdown.Registry{}
	reg.Add(func(context.Context) error {
		pendingAtClose = len(zmembers(w))
		recoverAtClose = len(listOf(w, "recover"))
		w.mr.Close()
		return nil
	})
	c.WithTracker(reg.Track)
	// slow durable writes: without the tracker Redis would close before they land
	c.durableHook = func() { time.Sleep(400 * time.Millisecond) }
	ctx, signal := context.WithCancel(context.Background())
	started := make(chan struct{})
	var once sync.Once
	w.onEvent = func(e string) {
		if e == "reserve-start" || strings.HasPrefix(e, "ktmb:UpdatePayment") {
			once.Do(func() { close(started) })
		}
	}
	go func() { <-started; signal() }()
	_ = shutdown.Run(ctx, 3*time.Second, reg, func(wctx context.Context) error {
		ictx, done := shutdown.InFlight(wctx)
		defer done()
		fn(ictx)
		return nil
	})
	return
}

func zmembers(w *world) []string         { m, _ := w.mr.ZMembers("buyer-pending-release"); return m }
func listOf(w *world, k string) []string { l, _ := w.mr.List(k); return l }

// (1) a hard drain must not close Redis before the in-flight cleanup wrote its
// durable pending-release record
func TestHardDrainKeepsRedisOpenUntilSeatReleaseRecordIsWritten(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.getDelay = 3 * time.Second // zinc hangs past the drain: only the hard cancel ends the call
	w.cancelStatus = false       // and KTMB will not confirm the cancel
	c := w.client(config.BuyerConfig{})
	pending, _ := w.runUnderShutdown(c, func(ctx context.Context) {
		_ = c.handleHold(ctx, dto())
	})
	if pending != 1 {
		t.Fatalf("the durable release record must exist when Redis closes, got %d", pending)
	}
}

// (2) same for a known-paid park: the recovery record is written before Redis closes
func TestHardDrainKeepsRedisOpenUntilRecoveryRecordIsWritten(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.payMode = "hang"
	c := w.client(config.BuyerConfig{ParkRetries: 1})
	_, recovered := w.runUnderShutdown(c, func(ctx context.Context) {
		_ = c.handleHold(ctx, dto())
	})
	if recovered != 1 {
		t.Fatalf("the recovery record must exist when Redis closes, got %d", recovered)
	}
}

// (3) if the attempt cannot be persisted the buy never reaches Pay: release + recycle
func TestAttemptSaveFailureIsAPrePurchaseFailure(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	w.onEvent = func(e string) {
		if e == "buying:01=OK" {
			w.mr.SetError("READONLY simulated") // the attempt write fails
		}
	}
	c := w.client(config.BuyerConfig{})
	if err := w.buy(c, context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.count("ktmb:UpdatePayment") != 0 || w.count("ktmb:GetBookingForUpdate") != 0 {
		t.Errorf("must not reach KTMB Buy/Pay: %s", w.log())
	}
	if w.cancels() != 1 || w.count("revert:01:force=true") != 1 {
		t.Errorf("want seat release + recycle: %s", w.log())
	}
}

// (4) the uncertain flag is persisted with the attempt
func TestUncertainFlagPersistedInAttemptStore(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	w.payMode = "http500"
	if err := w.buy(w.client(config.BuyerConfig{ParkRetries: 1}), context.Background()); err != nil {
		t.Fatal(err)
	}
	rec, ok, _ := attempt.Get(context.Background(), w.rc, id("01"), "")
	if !ok || !rec.Uncertain || rec.UncertainAt.IsZero() {
		t.Fatalf("record = %+v", rec)
	}
}

// the attempt id rides on recovering and machine/revert; a wallet sends none
func TestAttemptIdSentOnRevertAndRecoveringForCardOnly(t *testing.T) {
	for _, tc := range []struct{ name, attempt string }{{"card", attempt01}, {"wallet", ""}} {
		t.Run(tc.name+"/prepay-revert", func(t *testing.T) {
			w := newWorld(t)
			w.queue = []string{id("01")}
			if tc.attempt != "" {
				w.attempts[id("01")] = tc.attempt
			}
			w.bookStartOK = false
			if err := w.buy(w.client(config.BuyerConfig{}), context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(w.gotAttempt) != 1 || w.gotAttempt[0] != tc.attempt {
				t.Errorf("revert attemptId = %q, want %q", w.gotAttempt, tc.attempt)
			}
		})
		t.Run(tc.name+"/park-recovering", func(t *testing.T) {
			w := newWorld(t)
			w.queue = []string{id("01")}
			if tc.attempt != "" {
				w.attempts[id("01")] = tc.attempt
			}
			w.payMode = "http500"
			if err := w.buy(w.client(config.BuyerConfig{ParkRetries: 1}), context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(w.gotAttempt) != 1 || w.gotAttempt[0] != tc.attempt {
				t.Errorf("recovering attemptId = %q, want %q", w.gotAttempt, tc.attempt)
			}
		})
	}
}

// 409 stale_attempt on the guarded POSTs is dropped: no error, no retry
func TestStaleAttemptOnRevertAndRecoveringIsDropped(t *testing.T) {
	w := newWorld(t)
	w.queue = []string{id("01")}
	w.attempts[id("01")] = attempt01
	w.stale = true
	w.bookStartOK = false
	if err := w.buy(w.client(config.BuyerConfig{}), context.Background()); err != nil {
		t.Fatalf("stale revert must not error: %v", err)
	}
	if w.count("stale-refused") != 1 || w.count("revert:") != 0 {
		t.Errorf("one refused attempt, no retry: %s", w.log())
	}
	w2 := newWorld(t)
	w2.queue = []string{id("01")}
	w2.attempts[id("01")] = attempt01
	w2.stale = true
	w2.payMode = "http500"
	if err := w2.buy(w2.client(config.BuyerConfig{ParkRetries: 3}), context.Background()); err != nil {
		t.Fatalf("stale recovering must not error: %v", err)
	}
	if w2.count("stale-refused") != 1 {
		t.Errorf("recovering must not be retried after stale: %s", w2.log())
	}
}
