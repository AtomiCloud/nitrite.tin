package buyer

// Multi-slot booking (docs/plans/multi-slot-booking.md §5, §10 "Tin"): slotAware on/off,
// capabilities mode switch, accepted-time guard, hand-off codes, the pay fence
// (paying before Pay, pay-not-sent), Pay failures on feature rows, verified evidence,
// the feature recover queue, and "ordinary rows unchanged". A fake zinc + fake KTMB +
// in-memory redis; nothing here touches real KTMB, zinc or money.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/featureq"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/reserver"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/alicebob/miniredis/v2"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

const (
	attA     = "bbbbbbbb-0000-4000-8000-00000000000a"
	holdTime = "08:30:00"
)

// srow is one booking the fake zinc offers for the slot
type srow struct {
	id       string
	feature  bool
	accepted []string // acceptedTimes (feature rows)
	slots    []string // slotOptions (feature rows)
	party    bool
	attempt  string // paymentAttemptId answered by buying
}

func featureRow(n string, accepted ...string) srow {
	if len(accepted) == 0 {
		accepted = []string{"08:30:00", "09:00:00"}
	}
	return srow{id: id(n), feature: true, accepted: accepted, slots: accepted, attempt: attA}
}

func ordinaryRow(n string) srow { return srow{id: id(n)} }

type sworld struct {
	t  *testing.T
	mu sync.Mutex

	rows []srow
	// zinc scripting
	capsBody         string // body of GET machine/capabilities (when capsStatus is 200)
	capsStatus       int    // 0 = 200
	buyingStatus     map[string]int
	buyingCode       map[string]string
	payingStatus     int    // 0 = 200
	payingHang       bool   // paying never answers (until the request is cancelled)
	payingRedirect   bool   // paying answers 307 to a URL that answers a generic 200
	payingBody       string // body of a granted paying (default carries payStartedAt)
	ktmbPayRedirect  bool   // KTMB UpdatePayment answers 307 to a second URL
	stamps           map[string]time.Time
	notSentStatus    int
	evidenceStatus   int    // 0 = 200
	evidenceKind     string // kind the evidence answer reports ("" = echo the request)
	evidenceFailures int    // the first n evidence POSTs answer 500
	completeStatus   int    // 0 = 200
	completeCode     string

	// ktmb scripting
	payMode     string // ok | http500 | refuse
	refuseMsg   string
	bookStartOK bool

	// what zinc saw
	ev       []string
	evBodies []map[string]any
	payTok   []string // payToken of each paying
	notSent  []string // payToken of each pay-not-sent
	form     map[string]string
	onEvent  func(string)

	clock time.Time
	mr    *miniredis.Miniredis
	rc    *redis.Client
}

func newSWorld(t *testing.T) *sworld {
	w := &sworld{t: t, buyingStatus: map[string]int{}, buyingCode: map[string]string{}, payMode: "ok", bookStartOK: true,
		capsBody: `{"multiSlot":true,"payFence":true}`, clock: time.Now(), stamps: map[string]time.Time{}}
	w.mr = miniredis.RunT(t)
	w.rc = redis.NewClient(&redis.Options{Addr: w.mr.Addr()})
	return w
}

func (w *sworld) now() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.clock
}

func (w *sworld) advance(d time.Duration) {
	w.mu.Lock()
	w.clock = w.clock.Add(d)
	w.mu.Unlock()
}

func (w *sworld) rec(e string) {
	w.mu.Lock()
	w.ev = append(w.ev, e)
	w.stamps[e] = time.Now()
	cb := w.onEvent
	w.mu.Unlock()
	if cb != nil {
		cb(e)
	}
}

func (w *sworld) log() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.Join(w.ev, " | ")
}

func (w *sworld) count(sub string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, e := range w.ev {
		if strings.Contains(e, sub) {
			n++
		}
	}
	return n
}

func (w *sworld) indexOf(sub string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, e := range w.ev {
		if strings.Contains(e, sub) {
			return i
		}
	}
	return -1
}

// zincEvents is the zinc half of the log, in order
func (w *sworld) zincEvents() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for _, e := range w.ev {
		if strings.HasPrefix(e, "zinc:") {
			out = append(out, e)
		}
	}
	return out
}

func sortedQuery(q url.Values) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := []string{}
	for _, k := range keys {
		for _, v := range q[k] {
			parts = append(parts, k+"="+v)
		}
	}
	return strings.Join(parts, "&")
}

func (w *sworld) problem(rw http.ResponseWriter, status int, code string) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(status)
	_ = json.NewEncoder(rw).Encode(map[string]any{"type": "x", "data": map[string]any{"code": code}})
}

func (w *sworld) zincHandler() http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/api/v1.0/Booking/")
		last := p[strings.LastIndex(p, "/")+1:]
		w.rec(fmt.Sprintf("zinc:%s %s?%s", r.Method, strings.Replace(p, id(""), "", 1), sortedQuery(r.URL.Query())))
		switch {
		case r.Method == http.MethodGet && p == "machine/capabilities":
			if w.capsStatus != 0 && w.capsStatus != http.StatusOK {
				rw.WriteHeader(w.capsStatus)
				return
			}
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(w.capsBody))
		case r.Method == http.MethodGet && strings.HasPrefix(p, "reserve/"):
			ex := map[string]bool{}
			for _, e := range r.URL.Query()["exclude"] {
				ex[e] = true
			}
			for _, row := range w.rows {
				if ex[row.id] {
					continue
				}
				body := map[string]any{"id": row.id, "passenger": map[string]any{
					"fullName": "A B", "gender": "M", "passportExpiry": "2030-01-02", "passportNumber": "X1"}}
				if row.feature {
					if row.slots != nil {
						body["slotOptions"] = row.slots
					}
					if row.party {
						body["partyId"] = "cccccccc-0000-4000-8000-000000000001"
					}
					if row.accepted != nil {
						body["acceptedTimes"] = row.accepted
					}
				}
				rw.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(rw).Encode(body)
				return
			}
			rw.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && strings.HasPrefix(p, "buying/"):
			st := w.buyingStatus[last]
			if st == 0 {
				st = 200
			}
			if st != 200 {
				w.problem(rw, st, w.buyingCode[last])
				return
			}
			var attemptID any
			for _, row := range w.rows {
				if row.id == last && row.attempt != "" {
					attemptID = row.attempt
				}
			}
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]any{"id": last, "paymentAttemptId": attemptID})
		case r.Method == http.MethodPost && strings.HasPrefix(p, "machine/paying/"):
			w.mu.Lock()
			w.payTok = append(w.payTok, r.URL.Query().Get("payToken"))
			hang, st := w.payingHang, w.payingStatus
			w.mu.Unlock()
			if hang {
				<-r.Context().Done()
				return
			}
			if st != 0 && st != http.StatusOK {
				w.problem(rw, st, "pay_refused")
				return
			}
			if w.payingRedirect {
				http.Redirect(rw, r, "/elsewhere/granted", http.StatusTemporaryRedirect)
				return
			}
			// zinc answers EXACTLY attemptId, payToken and payStartedAt ({ATT}/{TOK} echo the request)
			body := w.payingBody
			if body == "" {
				body = `{"attemptId":"{ATT}","payToken":"{TOK}","payStartedAt":"2027-01-01T00:00:00Z"}`
			}
			body = strings.ReplaceAll(strings.ReplaceAll(body, "{ATT}", r.URL.Query().Get("attemptId")), "{TOK}", r.URL.Query().Get("payToken"))
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(body))
		case strings.HasPrefix(r.URL.Path, "/elsewhere/"):
			w.rec("zinc:REDIRECT-TARGET " + r.Method)
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "machine/pay-not-sent/"):
			w.mu.Lock()
			w.notSent = append(w.notSent, r.URL.Query().Get("payToken"))
			st := w.notSentStatus
			w.mu.Unlock()
			if st != 0 && st != http.StatusOK {
				w.problem(rw, st, "stale")
				return
			}
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "machine/attempt-evidence/"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.mu.Lock()
			w.evBodies = append(w.evBodies, body)
			fail := w.evidenceFailures > 0
			if fail {
				w.evidenceFailures--
			}
			st := w.evidenceStatus
			w.mu.Unlock()
			if fail {
				rw.WriteHeader(http.StatusInternalServerError)
				return
			}
			if st != 0 && st != http.StatusOK {
				rw.WriteHeader(st)
				return
			}
			rw.Header().Set("Content-Type", "application/json")
			k := "verified"
			if w.evidenceKind != "" {
				k = w.evidenceKind
			}
			_, _ = rw.Write([]byte(`{"kind":"` + k + `"}`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "machine/complete/"):
			_ = r.ParseMultipartForm(1 << 20)
			w.mu.Lock()
			w.form = map[string]string{}
			for k := range r.MultipartForm.Value {
				w.form[k] = r.FormValue(k)
			}
			w.form["query"] = sortedQuery(r.URL.Query())
			st := w.completeStatus
			w.mu.Unlock()
			if st != 0 && st != http.StatusOK {
				w.problem(rw, st, w.completeCode)
				return
			}
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "machine/revert/"),
			r.Method == http.MethodPost && strings.HasPrefix(p, "recovering/"):
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{}`))
		default:
			w.t.Errorf("unexpected zinc call %s %s", r.Method, r.URL.Path)
			rw.WriteHeader(http.StatusNotFound)
		}
	})
}

func (w *sworld) ktmbHandler() http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		step := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		w.rec("ktmb:" + step)
		out := func(status bool, msg string, data any) {
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]any{"status": status, "messages": []string{msg}, "data": data})
		}
		switch step {
		case "GetBookingForUpdate":
			out(w.bookStartOK, "m", map[string]any{"bookingData": "bd1", "userData": "ud1", "passengers": []any{map[string]any{"passengerData": "pd"}}})
		case "UpdatePassenger":
			out(true, "m", map[string]any{"bookingData": "bd2", "userData": "ud2", "paymentAmount": 10})
		case "UpdatePayment2": // the redirect target: a replayed Pay would land here
			out(true, "m", map[string]any{"bookingData": "bd3"})
		case "UpdatePayment":
			if w.ktmbPayRedirect {
				http.Redirect(rw, r, "http://"+r.Host+"/v1/bookshuttle/UpdatePayment2", http.StatusTemporaryRedirect)
				return
			}
			switch w.payMode {
			case "http500":
				rw.WriteHeader(http.StatusInternalServerError)
			case "refuse":
				msg := w.refuseMsg
				if msg == "" {
					msg = "refused"
				}
				out(false, msg, map[string]any{})
			default:
				out(true, "m", map[string]any{"bookingData": "bd3"})
			}
		case "Summary":
			out(true, "m", map[string]any{"userData": "ud4", "booking": map[string]any{"bookingNo": "KB1",
				"trips": []any{map[string]any{"tickets": []any{map[string]any{"ticketNo": "KT1"}}}}}})
		case "PrintTicketPdf":
			_, _ = rw.Write([]byte("%PDF-1.4 ticket"))
		case "Cancel":
			out(true, "m", nil)
		default:
			out(false, "m", nil)
		}
	})
}

func (w *sworld) client(cfg config.BuyerConfig) *Client {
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
	k := ktmb.New(context.Background(), ks.URL, ks.URL, "sig", &l, nil, ktmb.WarmConfig{})
	b := NewBuyer(k, &l, "+10000000000", 0, nil, []string{"wallet balance is insufficient"}, true)
	return &Client{
		buyer:        &b,
		zinc:         zc,
		logger:       &l,
		stateRedis:   &otelredis.OtelRedis{Client: w.rc},
		buyerCfg:     cfg,
		recovererCfg: config.RecovererConfig{QueueName: "recover"},
		recoverEncr:  jsonEnc[lib.RecoverDto]{},
		encr:         jsonEnc[reserver.ReserveDto]{},
		nowFn:        w.now,
		pendEncr:     jsonEnc[PendingRelease]{},
	}
}

func slotCfg() config.BuyerConfig {
	return config.BuyerConfig{SlotAware: true, PassOfferedIds: true, ParkRetries: 1, CompleteRetries: 1}
}

func (w *sworld) offer(c *Client) (zinc.BookingPrincipalRes, bool, error) {
	return c.offerSeat(context.Background(), w.now(), "", "JToW", "2027-01-01", holdTime, "ud", "bd")
}

func (w *sworld) buy(c *Client) error {
	return c.buy(context.Background(), "JToW", "2027-01-01", holdTime, "ud", "bd", "")
}

func (w *sworld) cancels() int { return w.count("ktmb:Cancel") }

func (w *sworld) intents() int64 {
	n, _ := w.rc.ZCard(context.Background(), payintent.DefaultQueue).Result()
	return n
}

func (w *sworld) featureQ() *featureq.Queue { return featureq.New(w.rc, "") }

// the one item on the feature queue, decoded
func (w *sworld) featureItem() (featureq.Item, lib.RecoverDto) {
	w.t.Helper()
	q := w.featureQ()
	it, err := q.Claim(context.Background(), time.Now(), time.Minute)
	if err != nil || it == nil {
		w.t.Fatalf("no feature item queued: %v %v", it, err)
	}
	var dto lib.RecoverDto
	if err := json.Unmarshal([]byte(it.Payload), &dto); err != nil {
		w.t.Fatal(err)
	}
	return *it, dto
}

// ---------------------------------------------------------------- slotAware on / off

// slotAware off: today's calls, byte for byte: no capabilities read, no slotAware on
// reserve, no query at all on buying
func TestSlotAwareOffSendsTodaysCalls(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{ordinaryRow("01")}
	cfg := slotCfg()
	cfg.SlotAware = false
	if _, ok, err := w.offer(w.client(cfg)); !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	want := []string{"zinc:GET reserve/JToW/2027-01-01/08:30:00?", "zinc:POST buying/01?"}
	got := w.zincEvents()
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %v want %v", got, want)
	}
}

// slotAware off and zinc nevertheless returns a feature row (a stale zinc, a bug): never bought
func TestSlotAwareOffReleasesAFeatureRow(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	cfg := slotCfg()
	cfg.SlotAware = false
	_, ok, err := w.offer(w.client(cfg))
	if ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if w.count("POST buying") != 0 || w.cancels() != 1 || w.count("capabilities") != 0 {
		t.Fatalf("a feature row must be released without buying: %s", w.log())
	}
}

// slotAware on + capabilities ok: reserve carries slotAware=true; an ordinary row's buying is still
// the plain call; a feature row's buying names the hold's time
func TestSlotAwareOnExactQueryParams(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{ordinaryRow("01")}
	if _, ok, err := w.offer(w.client(slotCfg())); !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	want := []string{"zinc:GET machine/capabilities?", "zinc:GET reserve/JToW/2027-01-01/08:30:00?slotAware=true", "zinc:POST buying/01?"}
	got := w.zincEvents()
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("ordinary row:\n got %v\nwant %v", got, want)
	}

	w2 := newSWorld(t)
	w2.rows = []srow{featureRow("02")}
	if _, ok, err := w2.offer(w2.client(slotCfg())); !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if got := w2.zincEvents(); got[len(got)-1] != "zinc:POST buying/02?time=08:30:00" {
		t.Fatalf("a feature row's buying names the train: %v", got)
	}
}

// the exclude list still rides along with slotAware
func TestSlotAwareReserveKeepsExcludeIds(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01"), featureRow("02")}
	w.buyingStatus[id("01")], w.buyingCode[id("01")] = 409, "booking_not_pending"
	if _, ok, err := w.offer(w.client(slotCfg())); !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if w.count("reserve/JToW/2027-01-01/08:30:00?exclude="+id("01")+"&slotAware=true") != 1 {
		t.Fatalf("second lookup must exclude the first booking: %s", w.log())
	}
}

// ---------------------------------------------------------------- capabilities mode switch

func TestCapabilitiesModeSwitch(t *testing.T) {
	cases := map[string]func(w *sworld){
		"old zinc without the route (404)": func(w *sworld) { w.capsStatus = 404 },
		"server error":                     func(w *sworld) { w.capsStatus = 500 },
		"multiSlot only":                   func(w *sworld) { w.capsBody = `{"multiSlot":true,"payFence":false}` },
		"payFence only":                    func(w *sworld) { w.capsBody = `{"multiSlot":false,"payFence":true}` },
		"garbage":                          func(w *sworld) { w.capsBody = `nope` },
		"empty object":                     func(w *sworld) { w.capsBody = `{}` },
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			// acts as old tin: no slotAware param, a feature row is released (fail closed)
			w := newSWorld(t)
			setup(w)
			w.rows = []srow{featureRow("01")}
			if _, ok, err := w.offer(w.client(slotCfg())); ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			if w.count("slotAware") != 0 || w.count("POST buying") != 0 || w.cancels() != 1 {
				t.Fatalf("feature row must be released, never bought, no slotAware param: %s", w.log())
			}
			// ordinary rows are bought as today
			w2 := newSWorld(t)
			setup(w2)
			w2.rows = []srow{ordinaryRow("02")}
			if _, ok, err := w2.offer(w2.client(slotCfg())); !ok || err != nil {
				t.Fatalf("ordinary: ok=%v err=%v", ok, err)
			}
			if w2.count("POST buying/02?") != 1 || w2.count("slotAware") != 0 {
				t.Fatalf("ordinary rows are bought as before: %s", w2.log())
			}
		})
	}
}

// the capabilities are cached 5 minutes, then re-read; the mode follows zinc both ways
func TestCapabilitiesAreReReadEveryFiveMinutes(t *testing.T) {
	w := newSWorld(t)
	c := w.client(slotCfg())
	if !c.slotAwareOn(context.Background()) || !c.slotAwareOn(context.Background()) {
		t.Fatal("zinc reports both: on")
	}
	if n := w.count("machine/capabilities"); n != 1 {
		t.Fatalf("one read serves the next 5 minutes: %d", n)
	}
	w.advance(4 * time.Minute)
	c.slotAwareOn(context.Background())
	if w.count("machine/capabilities") != 1 {
		t.Fatal("still cached at 4 minutes")
	}
	w.advance(2 * time.Minute) // zinc rolled back
	w.capsStatus = 404
	if c.slotAwareOn(context.Background()) {
		t.Fatal("zinc lost the route: fail closed, no 404 fallback to on")
	}
	w.advance(6 * time.Minute) // and forward again
	w.capsStatus = 0
	if !c.slotAwareOn(context.Background()) {
		t.Fatal("back on once zinc reports both")
	}
	if n := w.count("machine/capabilities"); n != 3 {
		t.Fatalf("reads = %d", n)
	}
}

func TestCapabilitiesWatcherReadsAtStart(t *testing.T) {
	w := newSWorld(t)
	c := w.client(slotCfg())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.watchCapabilities(ctx); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for w.count("machine/capabilities") == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if w.count("machine/capabilities") != 1 {
		t.Fatalf("read once at start: %s", w.log())
	}
	// and never when the flag is off
	w2 := newSWorld(t)
	cfg := slotCfg()
	cfg.SlotAware = false
	w2.client(cfg).watchCapabilities(context.Background())
	if w2.count("capabilities") != 0 {
		t.Fatal("flag off: no capabilities call at all")
	}
}

// ---------------------------------------------------------------- accepted-time guard

func TestAcceptedTimeGuardHandsTheSeatOn(t *testing.T) {
	w := newSWorld(t)
	// 01 does not accept 08:30 (a zinc/tin disagreement); 02 does
	w.rows = []srow{featureRow("01", "09:00:00", "09:30:00"), featureRow("02", "08:30", "09:00")}
	data, ok, err := w.offer(w.client(slotCfg()))
	if !ok || err != nil || data.Id.String() != id("02") {
		t.Fatalf("seat must go to 02: ok=%v err=%v id=%v", ok, err, data.Id)
	}
	if w.count("POST buying/01") != 0 {
		t.Fatalf("a booking that does not accept the train is never claimed: %s", w.log())
	}
	// "08:30" in acceptedTimes matches the hold's "08:30:00"
	if w.count("POST buying/02?time=08:30:00") != 1 {
		t.Fatalf("got %s", w.log())
	}
}

func TestAcceptedTimeGuardMissingAcceptedTimesIsAMismatch(t *testing.T) {
	w := newSWorld(t)
	r := featureRow("01")
	r.accepted = nil // slotOptions present, acceptedTimes missing
	w.rows = []srow{r}
	_, ok, err := w.offer(w.client(slotCfg()))
	if ok || err != nil || w.count("POST buying") != 0 || w.cancels() != 1 {
		t.Fatalf("ok=%v err=%v %s", ok, err, w.log())
	}
}

func TestAcceptedTimeGuardRespectsTheOfferBudget(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01", "10:00"), featureRow("02", "10:00"), featureRow("03", "10:00"), featureRow("04", "08:30")}
	cfg := slotCfg()
	cfg.MaxCardOffersPerSeat = 3
	_, ok, err := w.offer(w.client(cfg))
	if ok || err != nil || w.count("POST buying") != 0 || w.cancels() != 1 {
		t.Fatalf("3 offers spent: released, 04 never reached: ok=%v err=%v %s", ok, err, w.log())
	}
}

// ---------------------------------------------------------------- hand-off codes

func TestNewHandOffCodesForFeatureRows(t *testing.T) {
	for _, code := range []string{"booking_not_pending", "slot_not_acceptable", "party_pinned", "slot_required", "passenger_busy"} {
		w := newSWorld(t)
		w.rows = []srow{featureRow("01"), featureRow("02")}
		w.buyingStatus[id("01")], w.buyingCode[id("01")] = 409, code
		data, ok, err := w.offer(w.client(slotCfg()))
		if !ok || err != nil || data.Id.String() != id("02") {
			t.Fatalf("%s: seat must be offered to 02: ok=%v err=%v id=%v", code, ok, err, data.Id)
		}
		if w.cancels() != 0 {
			t.Errorf("%s: the seat is handed on, not released: %s", code, w.log())
		}
	}
}

// the same codes on an ORDINARY row keep today's generic refusal: release the seat
func TestNewHandOffCodesNeverHandOffOrdinaryRows(t *testing.T) {
	for _, code := range []string{"booking_not_pending", "slot_not_acceptable", "party_pinned", "slot_required", "passenger_busy"} {
		w := newSWorld(t)
		w.rows = []srow{ordinaryRow("01"), ordinaryRow("02")}
		w.buyingStatus[id("01")], w.buyingCode[id("01")] = 409, code
		_, ok, err := w.offer(w.client(slotCfg()))
		if ok || err != nil || w.cancels() != 1 || w.count("buying/02") != 0 {
			t.Fatalf("%s: an ordinary row releases the seat: ok=%v err=%v %s", code, ok, err, w.log())
		}
	}
}

func TestNewHandOffCodesUseExcludeListAndBudget(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01"), featureRow("02"), featureRow("03"), featureRow("04")}
	for _, n := range []string{"01", "02", "03"} {
		w.buyingStatus[id(n)], w.buyingCode[id(n)] = 409, "party_pinned"
	}
	cfg := slotCfg()
	cfg.MaxCardOffersPerSeat = 3
	_, ok, err := w.offer(w.client(cfg))
	if ok || err != nil {
		t.Fatalf("budget of 3 offers: released, ok=%v err=%v", ok, err)
	}
	if w.count("POST buying/04") != 0 || w.cancels() != 1 {
		t.Fatalf("a 4th offer: %s", w.log())
	}
	if w.count("exclude="+id("01")+"&exclude="+id("02")) != 1 {
		t.Fatalf("every offered id must be excluded on the next lookup: %s", w.log())
	}
	// only status 409 counts
	w2 := newSWorld(t)
	w2.rows = []srow{featureRow("01"), featureRow("02")}
	w2.buyingStatus[id("01")], w2.buyingCode[id("01")] = 400, "party_pinned"
	if _, ok, _ := w2.offer(w2.client(slotCfg())); ok || w2.cancels() != 1 {
		t.Fatalf("a 400 with that code is not a hand-off: %s", w2.log())
	}
}

// ---------------------------------------------------------------- the pay fence

// a feature row: intent durable -> paying (once) -> KTMB Pay -> Complete -> evidence BEFORE printing
// -> zinc complete carrying attempt, token and train
func TestFeatureRowFullBuyOrderAndParams(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	c := w.client(slotCfg())
	intentAtPaying := int64(-1)
	w.onEvent = func(e string) {
		if strings.HasPrefix(e, "zinc:POST machine/paying/") {
			intentAtPaying = w.intents()
		}
	}
	if err := w.buy(c); err != nil {
		t.Fatal(err)
	}
	order := []string{"zinc:POST buying/01?time=08:30:00", "ktmb:UpdatePassenger", "zinc:POST machine/paying/01", "ktmb:UpdatePayment",
		"ktmb:Summary", "zinc:POST machine/attempt-evidence/01", "ktmb:PrintTicketPdf", "zinc:POST machine/complete/01"}
	last := -1
	for _, step := range order {
		i := w.indexOf(step)
		if i < 0 || i <= last {
			t.Fatalf("step %q out of order (at %d, previous %d): %s", step, i, last, w.log())
		}
		last = i
	}
	if intentAtPaying != 1 {
		t.Errorf("the pay intent must be durable before paying is called: %d", intentAtPaying)
	}
	if w.count("machine/paying/") != 1 || w.count("paying/01?attemptId="+attA+"&payToken=") != 1 {
		t.Errorf("paying once, with attempt and token: %s", w.log())
	}
	tok := w.payTok[0]
	if tok == "" || w.form["payToken"] != tok || w.form["attemptId"] != attA || w.form["time"] != holdTime {
		t.Errorf("complete must carry attempt, the SAME token and the train: %v (token %s)", w.form, tok)
	}
	if len(w.evBodies) != 1 || w.evBodies[0]["kind"] != "verified" || w.evBodies[0]["ktmbBookingNo"] != "KB1" ||
		w.evBodies[0]["ktmbTicketNo"] != "KT1" || w.evBodies[0]["time"] != holdTime {
		t.Errorf("verified evidence with the KTMB numbers and the train: %v", w.evBodies)
	}
	if w.count("machine/attempt-evidence/01?attemptId="+attA+"&payToken="+tok) != 1 {
		t.Errorf("evidence is written as the grant holder: %s", w.log())
	}
	if w.intents() != 0 || w.cancels() != 0 || w.count("pay-not-sent") != 0 || w.count("machine/revert") != 0 {
		t.Errorf("a clean buy leaves nothing behind: %s", w.log())
	}
	rec, ok, _ := attempt.Get(context.Background(), w.rc, id("01"), attA)
	if !ok || rec.PayToken != tok {
		t.Errorf("the grant token is persisted with the attempt before it is asked for: %+v", rec)
	}
}

// the payToken is per invocation
func TestPayTokenIsPerInvocation(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	c := w.client(slotCfg())
	_ = w.buy(c)
	// a second hold of the same booking (it came back Pending): new invocation, new token
	_ = c.buy(context.Background(), "JToW", "2027-01-01", holdTime, "ud2", "bd2", "")
	if len(w.payTok) != 2 || w.payTok[0] == w.payTok[1] {
		t.Fatalf("one token per Pay invocation: %v", w.payTok)
	}
}

// ordinary rows with slot-aware on: every zinc call is exactly today's (no paying, no evidence,
// no payToken, no time) and the zinc call sequence equals the flag-off run minus the mode calls
func TestOrdinaryRowsAreByteIdenticalWithSlotAwareOn(t *testing.T) {
	run := func(on bool) ([]string, map[string]string) {
		w := newSWorld(t)
		w.rows = []srow{ordinaryRow("01")}
		w.rows[0].attempt = attA // a card booking
		cfg := slotCfg()
		cfg.SlotAware = on
		if err := w.buy(w.client(cfg)); err != nil {
			t.Fatal(err)
		}
		return w.zincEvents(), w.form
	}
	off, offForm := run(false)
	on, onForm := run(true)
	var onTrim []string
	for _, e := range on {
		if strings.Contains(e, "machine/capabilities") {
			continue
		}
		onTrim = append(onTrim, strings.Replace(e, "?slotAware=true", "?", 1))
	}
	if strings.Join(off, "\n") != strings.Join(onTrim, "\n") {
		t.Fatalf("ordinary calls changed:\n off %v\n on  %v", off, onTrim)
	}
	for _, e := range off {
		for _, banned := range []string{"paying", "pay-not-sent", "attempt-evidence", "payToken", "time="} {
			if strings.Contains(e, banned) {
				t.Errorf("an ordinary row must not touch %q: %s", banned, e)
			}
		}
	}
	for k := range onForm {
		if k == "payToken" || k == "time" {
			t.Errorf("an ordinary complete has no %s field: %v", k, onForm)
		}
	}
	if offForm["attemptId"] != attA || onForm["attemptId"] != attA {
		t.Errorf("a card booking still sends its attempt: %v %v", offForm, onForm)
	}
}

// paying fails (any non-2xx) -> no Pay, intent withdrawn, seat released, pay-not-sent with the SAME token,
// paying called exactly once
func TestPayingRefusedNeverPaysAndReportsPayNotSent(t *testing.T) {
	for _, st := range []int{409, 500, 404, 422} {
		w := newSWorld(t)
		w.rows = []srow{featureRow("01")}
		w.payingStatus = st
		c := w.client(slotCfg())
		if err := w.buy(c); err != nil {
			t.Fatal(err)
		}
		if w.count("ktmb:UpdatePayment") != 0 || w.count("machine/paying/") != 1 {
			t.Errorf("status %d: never Pay, paying exactly once: %s", st, w.log())
		}
		if w.intents() != 0 {
			t.Errorf("status %d: the pay intent must be withdrawn: %d", st, w.intents())
		}
		if w.cancels() != 1 {
			t.Errorf("status %d: the seat is released: %s", st, w.log())
		}
		if len(w.notSent) != 1 || w.notSent[0] != w.payTok[0] || w.notSent[0] == "" {
			t.Errorf("status %d: pay-not-sent with the same token: %v vs %v", st, w.notSent, w.payTok)
		}
		if w.count("machine/revert") != 0 || w.count("recovering") != 0 {
			t.Errorf("status %d: no force revert / no parking: %s", st, w.log())
		}
		if w.count("pay-not-sent/01?attemptId="+attA+"&payToken="+w.payTok[0]) != 1 {
			t.Errorf("status %d: pay-not-sent carries the attempt: %s", st, w.log())
		}
		if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 0 {
			t.Errorf("status %d: nothing parked", st)
		}
	}
}

// no answer at all (the grant may have landed): treated the same, never Pay
func TestPayingTimeoutNeverPays(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.payingHang = true
	cfg := slotCfg()
	cfg.ZincCallTimeoutSeconds = 1
	c := w.client(cfg)
	start := time.Now()
	if err := w.buy(c); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatalf("the grant call must be bounded")
	}
	if w.count("ktmb:UpdatePayment") != 0 || w.count("machine/paying/") != 1 || len(w.notSent) != 1 || w.notSent[0] != w.payTok[0] {
		t.Fatalf("a lost grant answer: no Pay, one paying, pay-not-sent with the token: %s notSent=%v", w.log(), w.notSent)
	}
	if w.intents() != 0 || w.cancels() != 1 {
		t.Errorf("intent withdrawn, seat released: %d %s", w.intents(), w.log())
	}
}

// a failure BEFORE paying (KTMB BookStart) also reports pay-not-sent, never a force revert
func TestFeaturePrePayFailureReportsPayNotSent(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.bookStartOK = false
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("machine/paying/") != 0 || len(w.notSent) != 1 || w.count("machine/revert") != 0 || w.cancels() != 1 {
		t.Fatalf("%s notSent=%v", w.log(), w.notSent)
	}
}

// the payEnabled dry run never asks for the fence (buyer.payEnabled stays untouched)
func TestFeatureDryRunNeverAsksForTheFence(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	c := w.client(slotCfg())
	c.buyer.payEnabled = false
	if err := w.buy(c); err != nil {
		t.Fatal(err)
	}
	if w.count("machine/paying/") != 0 || w.count("ktmb:UpdatePayment") != 0 || len(w.notSent) != 1 || w.cancels() != 1 {
		t.Fatalf("%s", w.log())
	}
	if w.mr.Exists("nitrite.tin:ktmb-wallet-low") {
		t.Fatal("a dry run is no evidence of an empty wallet")
	}
}

// a feature booking zinc binds no attempt to cannot be fenced: nothing is bought
func TestFeatureRowWithoutAttemptIdIsNotBought(t *testing.T) {
	w := newSWorld(t)
	r := featureRow("01")
	r.attempt = ""
	w.rows = []srow{r}
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("machine/paying/") != 0 || w.count("ktmb:UpdatePayment") != 0 || w.cancels() != 1 {
		t.Fatalf("%s", w.log())
	}
}

// ---------------------------------------------------------------- Pay failures on a feature row

// ANY Pay failure, including the known revertPatterns text, is uncertain: never release, never
// revert, parked on the feature queue as an uncertain item; the wallet-low flag is not raised
func TestFeaturePayFailureIsAlwaysUncertain(t *testing.T) {
	for name, set := range map[string]func(w *sworld){
		"revert pattern text": func(w *sworld) { w.payMode, w.refuseMsg = "refuse", "KTM Wallet balance is insufficient." },
		"other refusal":       func(w *sworld) { w.payMode, w.refuseMsg = "refuse", "something else" },
		"http 500":            func(w *sworld) { w.payMode = "http500" },
	} {
		t.Run(name, func(t *testing.T) {
			w := newSWorld(t)
			w.rows = []srow{featureRow("01")}
			set(w)
			if err := w.buy(w.client(slotCfg())); err != nil {
				t.Fatal(err)
			}
			if w.cancels() != 0 || w.count("machine/revert") != 0 || len(w.notSent) != 0 {
				t.Fatalf("a feature row is never released or reverted once Pay was sent: %s", w.log())
			}
			if w.count("recovering/01?attemptId="+attA) != 1 {
				t.Errorf("must move to recovering with the attempt: %s", w.log())
			}
			if w.mr.Exists("nitrite.tin:ktmb-wallet-low") {
				t.Error("the wallet-low flag belongs to the ordinary revert path")
			}
			if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 0 {
				t.Errorf("a feature item never goes to the plain recover queue (%d)", n)
			}
			it, dto := w.featureItem()
			if it.BookingID != id("01") || it.AttemptID != attA {
				t.Errorf("bookingId + attemptId travel in clear: %+v", it)
			}
			if !dto.Feature || !dto.Uncertain || dto.PayToken != w.payTok[0] || dto.AttemptId != attA || dto.UncertainAt == "" {
				t.Errorf("uncertain feature item with the grant token: %+v", dto)
			}
			if w.intents() != 0 {
				t.Errorf("the intent is done once the item is queued: %d", w.intents())
			}
		})
	}
}

// the SAME refusal on an ordinary row keeps today's behaviour: release, revert, wallet-low
func TestOrdinaryRevertPatternStillReleasesAndReverts(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{ordinaryRow("01")}
	w.payMode, w.refuseMsg = "refuse", "KTM Wallet balance is insufficient."
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.cancels() != 1 || w.count("machine/revert/01?force=true") != 1 || !w.mr.Exists("nitrite.tin:ktmb-wallet-low") || w.count("recovering") != 0 {
		t.Fatalf("%s", w.log())
	}
}

// ---------------------------------------------------------------- verified evidence

// complete answered 409 stale is NOT success: with the evidence committed the intent is finished only
// because of it; the answer is not retried
func TestFeatureCompleteStaleIsNotSuccess(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.completeStatus, w.completeCode = 409, "stale"
	c := w.client(slotCfg())
	c.buyerCfg.CompleteRetries = 3
	if err := w.buy(c); err != nil {
		t.Fatal(err)
	}
	if w.count("machine/complete/") != 1 {
		t.Errorf("a stale answer is final, not retried: %d", w.count("machine/complete/"))
	}
	if len(w.evBodies) < 1 || w.evBodies[0]["kind"] != "verified" {
		t.Fatalf("verified evidence must exist: %v", w.evBodies)
	}
	if w.intents() != 0 {
		t.Errorf("evidence committed -> intent done")
	}
	if w.cancels() != 0 || w.count("machine/revert") != 0 {
		t.Errorf("never released or reverted: %s", w.log())
	}
}

// stale complete AND the evidence cannot be written: nothing may be lost: the numbers, the train and
// the grant token go into the encrypted recover item, which any worker retries
func TestFeatureCompleteStaleWithEvidenceFailureParksTheNumbers(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.completeStatus, w.completeCode = 409, "stale"
	w.evidenceStatus = 500
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	_, dto := w.featureItem()
	if !dto.Feature || !dto.EvidencePending || dto.BookingNo != "KB1" || dto.TicketNo != "KT1" || dto.Time != holdTime ||
		dto.PayToken != w.payTok[0] || dto.AttemptId != attA {
		t.Fatalf("the recover item must carry train + numbers + grant token: %+v", dto)
	}
	if w.count("recovering/01") != 1 {
		t.Errorf("parked (Recovering) like any paid-but-unreported ticket: %s", w.log())
	}
}

// the evidence write fails right after Complete but its retry works: complete then succeeds, nothing parked
func TestFeatureEvidenceFailureAfterCompleteIsRetriedAndStillCompletes(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceFailures = 1
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("machine/attempt-evidence/") != 2 {
		t.Errorf("one retry: %s", w.log())
	}
	if w.count("machine/complete/") != 1 || w.count("recovering") != 0 || w.intents() != 0 {
		t.Errorf("%s", w.log())
	}
}

// evidence never works but the complete does: the completion IS the zinc commit (it carries the token)
func TestFeatureCompleteCommitsEvenWithoutEvidence(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceStatus = 500
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("machine/complete/") != 1 || w.intents() != 0 || w.count("recovering") != 0 {
		t.Fatalf("%s", w.log())
	}
	if w.form["payToken"] != w.payTok[0] {
		t.Errorf("the buyer's own complete carries the token: %v", w.form)
	}
}

// a zinc outage on complete: park with numbers, evidence flag reflects what zinc holds
func TestFeatureCompleteOutageParksWithNumbers(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.completeStatus, w.completeCode = 503, "down"
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	_, dto := w.featureItem()
	if dto.BookingNo != "KB1" || dto.EvidencePending || !dto.Feature || dto.PayToken == "" {
		t.Fatalf("%+v", dto)
	}
}

// an ORDINARY row's stale complete keeps today's answer: dropped as success
func TestOrdinaryStaleCompleteIsUnchanged(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{ordinaryRow("01")}
	w.rows[0].attempt = attA
	w.completeStatus, w.completeCode = 409, "stale_attempt"
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("attempt-evidence") != 0 || w.count("recovering") != 0 || w.intents() != 0 {
		t.Fatalf("%s", w.log())
	}
}

// ---------------------------------------------------------------- feature recover queue routing

// a pay intent whose buyer never finished is promoted to the FEATURE queue (routed by the item itself)
func TestPayIntentPromotionRoutesFeatureItems(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	c := w.client(slotCfg())
	// the buyer dies after Pay: complete hangs forever -> simulate by writing the intent like the buyer does
	dto := c.recoverRecord(mustUUID(t, id("01")), "JToW", "2027-01-01", holdTime, Passenger{FullName: "A"}, "", "", attA, true, w.now(),
		recoverExtra{Feature: true, PayToken: "tok"})
	enc, _ := c.recoverEncr.EncryptAny(dto)
	if err := payintent.Begin(context.Background(), w.rc, payintent.DefaultQueue, enc, id("01"), attA, w.now(), payIntentLease); err != nil {
		t.Fatal(err)
	}
	w.advance(payIntentLease + time.Second)
	c.drainPayIntents(context.Background())
	if n, _ := w.rc.LLen(context.Background(), "recover").Result(); n != 0 {
		t.Fatalf("a feature intent must not go to the plain queue: %d", n)
	}
	if has, _ := w.featureQ().Has(context.Background(), id("01"), attA); !has {
		t.Fatal("promoted to the feature queue with bookingId+attemptId in clear")
	}
	if w.intents() != 0 {
		t.Errorf("done after promotion")
	}
}

// the intent defers to an item already queued or claimed for the same booking+attempt
func TestPayIntentDefersToQueuedFeatureItem(t *testing.T) {
	w := newSWorld(t)
	c := w.client(slotCfg())
	dto := c.recoverRecord(mustUUID(t, id("01")), "JToW", "2027-01-01", holdTime, Passenger{FullName: "A"}, "", "", attA, true, w.now(),
		recoverExtra{Feature: true, PayToken: "tok"})
	enc, _ := c.recoverEncr.EncryptAny(dto)
	_ = payintent.Begin(context.Background(), w.rc, payintent.DefaultQueue, enc, id("01"), attA, w.now(), payIntentLease)
	_ = w.featureQ().Enqueue(context.Background(), id("01"), attA, "already-there")
	w.advance(payIntentLease + time.Second)
	c.drainPayIntents(context.Background())
	if n, _ := w.featureQ().Len(context.Background()); n != 1 {
		t.Fatalf("no duplicate promoted: %d", n)
	}
	if w.intents() != 1 {
		t.Fatalf("the intent is kept until the queued item is settled: %d", w.intents())
	}
	// an ordinary intent is promoted to the plain queue exactly as before
	w2 := newSWorld(t)
	c2 := w2.client(slotCfg())
	o := c2.recoverRecord(mustUUID(t, id("02")), "JToW", "2027-01-01", holdTime, Passenger{FullName: "A"}, "", "", "", true, w2.now())
	oe, _ := c2.recoverEncr.EncryptAny(o)
	_ = payintent.Begin(context.Background(), w2.rc, payintent.DefaultQueue, oe, id("02"), "", w2.now(), payIntentLease)
	w2.advance(payIntentLease + time.Second)
	c2.drainPayIntents(context.Background())
	if n, _ := w2.rc.LLen(context.Background(), "recover").Result(); n != 1 {
		t.Fatalf("an ordinary intent still goes to the plain queue: %d", n)
	}
	if strings.Contains(oe, "feature") || strings.Contains(oe, "payToken") {
		t.Errorf("an ordinary record's JSON carries none of the new fields: %s", oe)
	}
}

func mustUUID(t *testing.T, s string) openapi_types.UUID {
	t.Helper()
	var u openapi_types.UUID
	if err := u.UnmarshalText([]byte(s)); err != nil {
		t.Fatal(err)
	}
	return u
}

// ---------------------------------------------------------------- review round: redirects, grant, evidence timing

// a paying POST that zinc REDIRECTS to a URL answering a generic 200 is no grant: never Pay
func TestPayingRedirectIsNeverAGrant(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.payingRedirect = true
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("ktmb:UpdatePayment") != 0 || w.count("REDIRECT-TARGET") != 0 {
		t.Fatalf("the redirect must not even be followed, and Pay must not run: %s", w.log())
	}
	if len(w.notSent) != 1 || w.cancels() != 1 || w.intents() != 0 {
		t.Fatalf("aborted with pay-not-sent: %s", w.log())
	}
}

// a 2xx that is not a real grant (no payStartedAt / echoes another attempt or token) is not a grant
func TestPayingGenericOKIsNotAGrant(t *testing.T) {
	for name, body := range map[string]string{
		"empty object":    `{}`,
		"not json":        `ok`,
		"other attempt":   `{"attemptId":"cccccccc-0000-4000-8000-00000000000c","payToken":"{TOK}","payStartedAt":"2027-01-01T00:00:00Z"}`,
		"other token":     `{"attemptId":"{ATT}","payToken":"someone-else","payStartedAt":"2027-01-01T00:00:00Z"}`,
		"zero started at": `{"attemptId":"{ATT}","payToken":"{TOK}","payStartedAt":"0001-01-01T00:00:00Z"}`,
		"no started at":   `{"attemptId":"{ATT}","payToken":"{TOK}"}`,
		"no attempt echo": `{"payToken":"{TOK}","payStartedAt":"2027-01-01T00:00:00Z"}`,
		"no token echo":   `{"attemptId":"{ATT}","payStartedAt":"2027-01-01T00:00:00Z"}`,
	} {
		w := newSWorld(t)
		w.rows = []srow{featureRow("01")}
		w.payingBody = body
		if err := w.buy(w.client(slotCfg())); err != nil {
			t.Fatal(err)
		}
		if w.count("ktmb:UpdatePayment") != 0 || len(w.notSent) != 1 {
			t.Errorf("%s: must not Pay: %s", name, w.log())
		}
	}
}

// the production schema: attemptId, payToken and payStartedAt, all echoed correctly
func TestPayingGrantEchoIsAccepted(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.payingBody = `{"attemptId":"{ATT}","payToken":"{TOK}","payStartedAt":"2027-01-01T00:00:00Z"}`
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.count("ktmb:UpdatePayment") != 1 {
		t.Fatalf("%s", w.log())
	}
}

// KTMB answers Pay with a 307: it is never replayed at the target; the outcome is uncertain (parked)
func TestKtmbPayRedirectIsNeverReplayed(t *testing.T) {
	for _, row := range []srow{featureRow("01")} {
		w := newSWorld(t)
		w.rows = []srow{row}
		w.ktmbPayRedirect = true
		if err := w.buy(w.client(slotCfg())); err != nil {
			t.Fatal(err)
		}
		if w.count("ktmb:UpdatePayment2") != 0 || w.count("ktmb:UpdatePayment") != 1 {
			t.Fatalf("feature=%v: the Pay must not be replayed: %s", row.feature, w.log())
		}
		if w.cancels() != 0 {
			t.Fatalf("feature=%v: an unknown Pay outcome never releases the seat: %s", row.feature, w.log())
		}
	}
}

// the verified evidence is written BEFORE the post-Complete sleep (the numbers are in memory only until then)
func TestEvidenceIsWrittenBeforeThePostCompleteSleep(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	c := w.client(slotCfg())
	c.buyer.sleepBuffer = 1
	if err := w.buy(c); err != nil {
		t.Fatal(err)
	}
	var ev, printed time.Time
	w.mu.Lock()
	for e, at := range w.stamps {
		if strings.Contains(e, "machine/attempt-evidence/") {
			ev = at
		}
		if e == "ktmb:PrintTicketPdf" {
			printed = at
		}
	}
	w.mu.Unlock()
	if ev.IsZero() || printed.IsZero() || printed.Sub(ev) < 800*time.Millisecond {
		t.Fatalf("evidence must precede the sleep before printing: evidence %v print %v", ev, printed)
	}
}

// if the evidence cannot be written, a durable encrypted item holds numbers + train + token BEFORE the print
func TestEvidenceFailureQueuesADurableItemBeforePrinting(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceStatus = 500
	itemAtPrint := int64(-1)
	w.onEvent = func(e string) {
		if e == "ktmb:PrintTicketPdf" {
			itemAtPrint, _ = w.featureQ().Len(context.Background())
		}
	}
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if itemAtPrint != 1 {
		t.Fatalf("a durable recover item must exist before printing: %d", itemAtPrint)
	}
	// the zinc complete (carrying the token) then commits; the intent is finished by that completion
	if w.count("machine/complete/") != 1 || w.intents() != 0 {
		t.Fatalf("%s", w.log())
	}
	_, dto := w.featureItem()
	if !dto.EvidencePending || dto.BookingNo != "KB1" || dto.TicketNo != "KT1" || dto.Time != holdTime || dto.PayToken != w.payTok[0] {
		t.Fatalf("%+v", dto)
	}
}

// evidence pending AND complete stale/failing: the pay intent is KEPT until zinc commits one of them
func TestPayIntentKeptWhileEvidenceIsPending(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceStatus = 500
	w.completeStatus, w.completeCode = 409, "stale"
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if w.intents() != 1 {
		t.Fatalf("the intent must stay until the evidence or the completion is committed: %d", w.intents())
	}
	// and the intent drain defers to the queued item rather than promoting a duplicate
	w.advance(payIntentLease + time.Second)
	c := w.client(slotCfg())
	c.drainPayIntents(context.Background())
	if n, _ := w.featureQ().Len(context.Background()); n < 1 {
		t.Fatal("the item stays queued")
	}
}

// the zinc evidence/complete calls of a feature row never follow a redirect either
func TestFeatureMachineCallsRefuseRedirects(t *testing.T) {
	var hits int
	target := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { hits++; _, _ = rw.Write([]byte(`{}`)) }))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		http.Redirect(rw, r, target.URL+"/x", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	zc, _ := zinc.NewClient(srv.URL)
	l := zerolog.Nop()
	c := &Client{zinc: zc, logger: &l}
	if err := c.writeVerifiedEvidence(context.Background(), mustUUID(t, id("01")), attA, "tok", "KB1", "KT1", holdTime); err == nil {
		t.Fatal("a redirected evidence write is not a success")
	}
	if err := c.completeOnce(context.Background(), mustUUID(t, id("01")), "KB1", "KT1", 1, "MYR", []byte("pdf"), attA,
		completeExtra{Feature: true, PayToken: "tok", Train: holdTime}); err == nil {
		t.Fatal("a redirected complete is not a success")
	}
	if hits != 0 {
		t.Fatalf("the redirect target must never be called: %d", hits)
	}
}

// concurrent capability probes never leave an older answer in place of a newer one
func TestCapabilitiesProbesAreSerialised(t *testing.T) {
	w := newSWorld(t)
	c := w.client(slotCfg())
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			for j := 0; j < 20; j++ {
				c.refreshCapabilities(context.Background())
			}
			done <- struct{}{}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	w.capsStatus = 500
	c.refreshCapabilities(context.Background())
	if c.slotAwareOn(context.Background()) {
		t.Fatal("the latest probe (failed) must win")
	}
}

// evidence NOT committed and the fallback item NOT written: nothing is printed, the pay intent stays
func TestNoDurableRecordMeansNoPrintAndTheIntentStays(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceStatus = 500
	w.rc.Set(context.Background(), "recover-feature", "not-a-list", 0) // the feature queue cannot take the item
	w.onEvent = func(e string) {                                       // and the outbox cannot take a write either: nothing can hold the numbers
		if strings.Contains(e, "attempt-evidence") {
			w.rc.Del(context.Background(), payintent.DefaultQueue)
			w.rc.Set(context.Background(), payintent.DefaultQueue, "broken", 0)
		}
	}
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Logf("buy: %v", err)
	}
	if w.count("ktmb:PrintTicketPdf") != 0 {
		t.Fatalf("the ticket must not be printed without a durable record: %s", w.log())
	}
	if w.cancels() != 0 || w.count("pay-not-sent") != 0 {
		t.Fatalf("a paid seat is never released: %s", w.log())
	}
}

// KTMB Pay redirects are refused for FEATURE rows only: ordinary rows keep the shared client
func TestOrdinaryPayKeepsTheDefaultRedirectBehaviour(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{ordinaryRow("01")}
	w.ktmbPayRedirect = true
	_ = w.buy(w.client(slotCfg()))
	if w.count("ktmb:UpdatePayment2") == 0 {
		t.Fatalf("an ordinary row's Pay is byte-identical to before (redirects followed): %s", w.log())
	}
}

// zinc evidence AND the feature queue fail: the pay intent itself carries booking + ticket numbers,
// train, verified kind and the grant token; a drain then promotes the intent as a strong item
func TestNumbersLiveInThePayIntentWhenEvidenceAndQueueFail(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceStatus = 500
	w.completeStatus = 500
	w.rc.Set(context.Background(), "recover-feature", "not-a-list", 0)
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Logf("buy: %v", err)
	}
	members, _ := w.rc.ZRange(context.Background(), payintent.DefaultQueue, 0, -1).Result()
	if len(members) != 1 {
		t.Fatalf("the intent must stay: %v", members)
	}
	var dto lib.RecoverDto
	if err := json.Unmarshal([]byte(members[0]), &dto); err != nil {
		t.Fatal(err)
	}
	if dto.BookingNo != "KB1" || dto.TicketNo != "KT1" || dto.Time != holdTime || dto.PayToken != w.payTok[0] ||
		dto.EvidenceKind != zinc.EvidenceVerified || !dto.EvidencePending || !dto.Feature {
		t.Fatalf("the intent must carry everything recovery needs: %+v", dto)
	}
	w.rc.Del(context.Background(), "recover-feature")
	w.advance(payIntentLease + time.Hour)
	w.client(slotCfg()).drainPayIntents(context.Background())
	_, got := w.featureItem()
	if got.BookingNo != "KB1" || got.TicketNo != "KT1" || got.PayToken != w.payTok[0] {
		t.Fatalf("%+v", got)
	}
}

// another buyer's drain promoted and deleted the numberless intent first: a proof-bearing record is
// UPSERTED as a fresh, immediately due outbox entry (zinc evidence and the feature queue both failed)
func TestProofRecordIsUpsertedWhenTheIntentIsGone(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceStatus = 500
	w.completeStatus = 500
	w.rc.Set(context.Background(), "recover-feature", "not-a-list", 0)
	w.onEvent = func(e string) {
		if strings.Contains(e, "attempt-evidence") {
			w.rc.Del(context.Background(), payintent.DefaultQueue) // the other buyer's drain took it
		}
	}
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Logf("buy: %v", err)
	}
	members, _ := w.rc.ZRange(context.Background(), payintent.DefaultQueue, 0, -1).Result()
	if len(members) != 1 {
		t.Fatalf("a proof-bearing record must exist: %v", members)
	}
	var dto lib.RecoverDto
	if err := json.Unmarshal([]byte(members[0]), &dto); err != nil {
		t.Fatal(err)
	}
	if dto.BookingNo != "KB1" || dto.TicketNo != "KT1" || dto.PayToken != w.payTok[0] || dto.EvidenceKind != zinc.EvidenceVerified {
		t.Fatalf("%+v", dto)
	}
	if w.count("ktmb:PrintTicketPdf") == 0 {
		t.Fatalf("with a durable record the ticket is printed: %s", w.log())
	}
}

// zinc answers a verified write with an OBSERVED record (contested ownership): not committed verified
// evidence, so the numbers go to the durable recover item
func TestObservedAnswerIsNotCommittedEvidence(t *testing.T) {
	w := newSWorld(t)
	w.rows = []srow{featureRow("01")}
	w.evidenceKind = "observed"
	if err := w.buy(w.client(slotCfg())); err != nil {
		t.Fatal(err)
	}
	if n, _ := w.featureQ().Len(context.Background()); n != 1 {
		t.Fatalf("the numbers must be queued durably: %d %s", n, w.log())
	}
}
