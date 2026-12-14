package buyer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/rs/zerolog"
)

// fakeZinc models zinc's reserve queue: GET reserve returns the first booking
// that has not been declined/unknown (zinc skips those), POST buying answers
// the scripted status for that booking id.
type fakeZinc struct {
	mu       sync.Mutex
	queue    []string       // booking ids, in queue order
	buying   map[string]int // id -> buying status
	skip     map[string]bool
	repeat   bool // keep returning the first booking even after it failed
	events   []string
	releases []string
}

func id(n string) string { return "aaaaaaaa-0000-4000-8000-0000000000" + n }

func (f *fakeZinc) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/Booking/reserve/"):
			for _, q := range f.queue {
				if f.skip[q] && !f.repeat {
					continue
				}
				f.events = append(f.events, "reserve:"+q[len(q)-2:])
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"id": q})
				return
			}
			f.events = append(f.events, "reserve:none")
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/Booking/buying/"):
			bid := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			st := f.buying[bid]
			f.events = append(f.events, "buying:"+bid[len(bid)-2:]+"="+http.StatusText(st))
			if st != http.StatusOK {
				f.skip[bid] = true // declined card is Invalid / open charge: zinc stops offering it
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(st)
			_, _ = w.Write([]byte(`{"type":"x"}`))
		default:
			t.Errorf("unexpected zinc call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

func newOfferClient(t *testing.T, f *fakeZinc, cfg config.BuyerConfig, clock *time.Time) *Client {
	t.Helper()
	if f.skip == nil {
		f.skip = map[string]bool{}
	}
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	zc, err := zinc.NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	l := zerolog.Nop()
	return &Client{
		zinc:     zc,
		logger:   &l,
		buyerCfg: cfg,
		nowFn:    func() time.Time { return *clock },
		releaseFn: func(_ context.Context, _, bd string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.releases = append(f.releases, bd)
			return nil
		},
	}
}

func run(c *Client, clock time.Time, reservedAt string) (zinc.BookingPrincipalRes, bool, error) {
	return c.offerSeat(context.Background(), clock, reservedAt, "JToW", "01-01-2027", "08:30:00", "ud", "bd")
}

func joined(e []string) string { return strings.Join(e, ",") }

func TestOfferWalletBookingBuysFirstTry(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{queue: []string{id("01")}, buying: map[string]int{id("01"): 200}}
	c := newOfferClient(t, f, config.BuyerConfig{}, &now)
	data, ok, err := run(c, now, "")
	if err != nil || !ok || data.Id.String() != id("01") {
		t.Fatalf("got ok=%v err=%v id=%v", ok, err, data.Id)
	}
	if len(f.releases) != 0 {
		t.Errorf("seat must not be released, got %v", f.releases)
	}
}

func TestOfferDeclinedHandsSeatToNextBooking(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{queue: []string{id("01"), id("02")}, buying: map[string]int{id("01"): 402, id("02"): 200}}
	c := newOfferClient(t, f, config.BuyerConfig{}, &now)
	data, ok, err := run(c, now, "")
	if err != nil || !ok || data.Id.String() != id("02") {
		t.Fatalf("seat must go to booking 02, got ok=%v err=%v id=%v", ok, err, data.Id)
	}
	want := "reserve:01,buying:01=Payment Required,reserve:02,buying:02=OK"
	if joined(f.events) != want {
		t.Errorf("events = %s, want %s", joined(f.events), want)
	}
	if len(f.releases) != 0 {
		t.Errorf("seat must not be released, got %v", f.releases)
	}
}

func TestOfferThreeOffersExhaustedReleases(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{
		queue:  []string{id("01"), id("02"), id("03"), id("04")},
		buying: map[string]int{id("01"): 402, id("02"): 409, id("03"): 402, id("04"): 200},
	}
	c := newOfferClient(t, f, config.BuyerConfig{MaxCardOffersPerSeat: 3}, &now)
	_, ok, err := run(c, now, "")
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if strings.Contains(joined(f.events), "04") {
		t.Errorf("a 4th offer was made: %s", joined(f.events))
	}
	if len(f.releases) != 1 || f.releases[0] != "bd" {
		t.Errorf("seat must be released once, got %v", f.releases)
	}
}

func TestOfferTimeBudgetSpentReleases(t *testing.T) {
	pop := time.Now()
	clock := pop
	f := &fakeZinc{queue: []string{id("01"), id("02")}, buying: map[string]int{id("01"): 402, id("02"): 200}}
	c := newOfferClient(t, f, config.BuyerConfig{CardOfferBudgetSeconds: 30}, &clock)
	// the first buying call "takes" 31 s: the clock jumps once booking 01 is refused
	orig := c.nowFn
	c.nowFn = func() time.Time {
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.Contains(joined(f.events), "buying:01") {
			return orig().Add(31 * time.Second)
		}
		return orig()
	}
	_, ok, err := run(c, pop, "")
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if strings.Contains(joined(f.events), "02") {
		t.Errorf("must not offer after the budget: %s", joined(f.events))
	}
	if len(f.releases) != 1 {
		t.Errorf("seat must be released once, got %v", f.releases)
	}
}

// 409 card_auth_unknown: the booking holds an open charge, so the SAME seat
// must never be bought for it; zinc skips it and the seat goes elsewhere or is released
func TestOfferUnknownNeverReusesSeatForSameBooking(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{queue: []string{id("01")}, buying: map[string]int{id("01"): 409}}
	c := newOfferClient(t, f, config.BuyerConfig{}, &now)
	_, ok, err := run(c, now, "")
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if n := strings.Count(joined(f.events), "buying:01"); n != 1 {
		t.Errorf("booking 01 must be offered exactly once, got %d: %s", n, joined(f.events))
	}
	if len(f.releases) != 1 {
		t.Errorf("seat must be released, got %v", f.releases)
	}
}

// defence in depth: even if zinc keeps returning a booking that failed, tin never re-offers it
func TestOfferRepeatBookingFromZincIsNotRetried(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{queue: []string{id("01")}, buying: map[string]int{id("01"): 409}, repeat: true}
	c := newOfferClient(t, f, config.BuyerConfig{}, &now)
	_, ok, err := run(c, now, "")
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if n := strings.Count(joined(f.events), "buying:01"); n != 1 {
		t.Errorf("booking 01 posted %d times: %s", n, joined(f.events))
	}
	if len(f.releases) != 1 {
		t.Errorf("want one release, got %v", f.releases)
	}
}

func TestOfferNoBookingReleases(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{}
	c := newOfferClient(t, f, config.BuyerConfig{}, &now)
	_, ok, err := run(c, now, "")
	if err != nil || ok || len(f.releases) != 1 {
		t.Fatalf("ok=%v err=%v releases=%v", ok, err, f.releases)
	}
}

// the existing bug: any other non-200 from buying left the seat held
func TestOfferOtherNon200ReleasesSeat(t *testing.T) {
	for _, st := range []int{400, 404, 500} {
		now := time.Now()
		f := &fakeZinc{queue: []string{id("01"), id("02")}, buying: map[string]int{id("01"): st, id("02"): 200}}
		c := newOfferClient(t, f, config.BuyerConfig{}, &now)
		_, ok, err := run(c, now, "")
		if err != nil || ok {
			t.Fatalf("status %d: want released, got ok=%v err=%v", st, ok, err)
		}
		if len(f.releases) != 1 {
			t.Errorf("status %d: seat must be released, got %v", st, f.releases)
		}
		if strings.Contains(joined(f.events), "02") {
			t.Errorf("status %d must not hand off: %s", st, joined(f.events))
		}
	}
}

func TestOfferStaleSeatNotReofferedToCard(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{queue: []string{id("01"), id("02")}, buying: map[string]int{id("01"): 402, id("02"): 200}}
	c := newOfferClient(t, f, config.BuyerConfig{MaxSeatAgeForCardSeconds: 120}, &now)
	old := now.Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	_, ok, err := run(c, now, old)
	if err != nil || ok {
		t.Fatalf("want released, got ok=%v err=%v", ok, err)
	}
	if strings.Contains(joined(f.events), "02") || len(f.releases) != 1 {
		t.Errorf("events=%s releases=%v", joined(f.events), f.releases)
	}
}

func TestOfferFreshSeatWithReservedAtStillHandsOff(t *testing.T) {
	now := time.Now()
	f := &fakeZinc{queue: []string{id("01"), id("02")}, buying: map[string]int{id("01"): 402, id("02"): 200}}
	c := newOfferClient(t, f, config.BuyerConfig{MaxSeatAgeForCardSeconds: 120}, &now)
	_, ok, err := run(c, now, now.Add(-10*time.Second).UTC().Format(time.RFC3339))
	if err != nil || !ok {
		t.Fatalf("want handoff, got ok=%v err=%v", ok, err)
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
