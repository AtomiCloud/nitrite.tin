package recoverer

// Multi-slot / party ("feature") recovery (docs/plans/multi-slot-booking.md §4.4, §5, §10):
// a fenced feature row is never recycled or marked duplicate; it ends with attempt-bound
// evidence or manual intervention, and zinc's evidence is written before any terminal drop.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

const (
	featAttempt = "11111111-2222-4333-8444-555555555555"
	futureDate  = "01-01-2030"
	featTrain   = "08:30:00"
)

// fstub is a fake zinc for one feature booking
type fstub struct {
	t  *testing.T
	mu sync.Mutex

	status            string // booking status
	attemptID         string // the live attempt
	payStarted        bool
	feature           bool
	bookingNo         string // admin read booking number
	evidence          []zinc.AttemptEvidenceRes
	evidencePut       int // status of POST evidence (0 = 200)
	failEvPost        int // first n evidence POSTs answer 500
	manualCode        int
	completeSt        int
	slot              []zinc.BookingPrincipalRes // search results (other bookings of the slot)
	machineMiss       bool
	expireQuery       []string
	evidenceRecorded  string // the kind zinc answers for every evidence write ('' = echo)
	expireBody        []string
	expireCT          []string
	fenceOnRecovering bool // the fence is granted the moment the row moves to Recovering

	calls    []string
	evPosts  []zinc.AttemptEvidenceReq
	evQuery  []string
	forms    []map[string]string
	parked   []string
	expected []string
}

func (s *fstub) rec(e string) {
	s.mu.Lock()
	s.calls = append(s.calls, e)
	s.mu.Unlock()
}

func (s *fstub) count(sub string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if strings.Contains(c, sub) {
			n++
		}
	}
	return n
}

func (s *fstub) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/api/v1.0/Booking")
		s.rec(r.Method + " " + p)
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(p, "/machine/attempt-evidence/"):
			_ = json.NewEncoder(w).Encode(s.evidence)
		case r.Method == http.MethodPost && strings.HasPrefix(p, "/machine/attempt-evidence/"):
			var body zinc.AttemptEvidenceReq
			_ = json.NewDecoder(r.Body).Decode(&body)
			s.mu.Lock()
			s.evPosts = append(s.evPosts, body)
			s.evQuery = append(s.evQuery, r.URL.RawQuery)
			fail := s.failEvPost > 0
			if fail {
				s.failEvPost--
			}
			st := s.evidencePut
			s.mu.Unlock()
			if fail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if st != 0 {
				w.WriteHeader(st)
				return
			}
			k := body.Kind // zinc records what was asked, unless the test says it recorded something else
			s.mu.Lock()
			if s.evidenceRecorded != "" {
				k = s.evidenceRecorded
			}
			s.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]string{"kind": k})
		case r.Method == http.MethodGet && strings.HasPrefix(p, "/machine/booking/"):
			if s.machineMiss {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			st, tm := s.status, featTrain
			body := zinc.BookingPrincipalRes{Status: &st, Time: &tm}
			if s.attemptID != "" {
				body.PaymentAttemptId = uuidOf(s.t, s.attemptID)
			}
			if s.feature {
				body.SlotOptions = &[]string{"08:30:00", "09:00:00"}
				body.AcceptedTimes = &[]string{"08:30:00", "09:00:00"}
			}
			if s.payStarted {
				at := time.Now().Add(-2 * time.Hour)
				body.PayStartedAt = &at
			}
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodGet && p == "":
			_ = json.NewEncoder(w).Encode(append([]zinc.BookingPrincipalRes{}, s.slot...))
		case r.Method == http.MethodGet && strings.HasPrefix(p, "/"):
			st := s.status
			bn := s.bookingNo
			res := zinc.BookingRes{Principal: zinc.BookingPrincipalRes{Status: &st}}
			if bn != "" {
				res.Principal.BookingNo = &bn
			}
			_ = json.NewEncoder(w).Encode(res)
		case r.Method == http.MethodPost && strings.HasPrefix(p, "/recovery-expire"):
			raw, _ := io.ReadAll(r.Body)
			s.mu.Lock()
			s.expireQuery = append(s.expireQuery, r.URL.RawQuery)
			s.expireBody = append(s.expireBody, string(raw))
			s.expireCT = append(s.expireCT, r.Header.Get("Content-Type"))
			s.mu.Unlock()
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "/recovering/"):
			s.mu.Lock()
			if s.fenceOnRecovering {
				s.payStarted, s.status = true, "Recovering"
			}
			s.mu.Unlock()
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "/manual-intervention/"):
			s.mu.Lock()
			s.parked = append(s.parked, p)
			s.expected = append(s.expected, r.URL.Query().Get("expectedStatus"))
			code := s.manualCode
			s.mu.Unlock()
			if code != 0 {
				w.WriteHeader(code)
				return
			}
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasPrefix(p, "/machine/complete/"):
			_ = r.ParseMultipartForm(1 << 20)
			form := map[string]string{"query": r.URL.RawQuery}
			for k := range r.MultipartForm.Value {
				form[k] = r.FormValue(k)
			}
			s.mu.Lock()
			s.forms = append(s.forms, form)
			st := s.completeSt
			s.mu.Unlock()
			if st != 0 {
				w.WriteHeader(st)
				return
			}
			_, _ = w.Write([]byte(`{}`))
		default:
			// recover-revert, duplicate, ... are NEVER expected for a fenced feature row
			s.t.Errorf("unexpected zinc call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
}

type fenv struct {
	c  *Client
	s  *fstub
	rc *redis.Client
	mr *miniredis.Miniredis
}

func newFenv(t *testing.T, s *fstub) *fenv {
	t.Helper()
	s.t = t
	srv := httptest.NewServer(s.handler())
	t.Cleanup(srv.Close)
	zc, err := zinc.NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	l := zerolog.Nop()
	c := &Client{
		zinc: zc, logger: &l, loc: sgLoc(t), encr: jsonEnc{},
		stateRedis: &otelredis.OtelRedis{Client: rc},
		config:     config.RecovererConfig{MaxAttempts: 3, UncertainGraceMinutes: 60, FeatureLeaseSeconds: 60},
	}
	c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		t.Errorf("the KTMB scan must not run in this case")
		return nil, errors.New("unexpected scan")
	}
	c.printTicket = printer(map[string]string{"KB1": livePDF, "KB-OTHER": livePDF})
	return &fenv{c: c, s: s, rc: rc, mr: mr}
}

func fencedStub() *fstub {
	return &fstub{status: "Recovering", attemptID: featAttempt, payStarted: true, feature: true}
}

func featDto() lib.RecoverDto {
	return lib.RecoverDto{
		BookingId: testBookingId, Direction: "WToJ", Date: futureDate, Time: featTrain, PassportNumber: "E1234567X",
		AttemptId: featAttempt, Feature: true, Uncertain: true, UncertainAt: time.Now().Add(-3 * time.Hour).UTC().Format(time.RFC3339),
	}
}

func (e *fenv) neverCycle(t *testing.T) {
	t.Helper()
	if e.s.count("recover-revert") != 0 || e.s.count("/duplicate/") != 0 {
		t.Fatalf("a fenced feature row must never be recycled or marked duplicate: %v", e.s.calls)
	}
}

// ---------------------------------------------------------------- fenced rows

// tin crashed before parking the ticket, but zinc holds a verified record: complete from it, no scan
func TestFencedCompletesFromZincsVerifiedEvidence(t *testing.T) {
	s := fencedStub()
	s.evidence = []zinc.AttemptEvidenceRes{{Kind: zinc.EvidenceObserved, KtmbBookingNo: "KB-OTHER", KtmbTicketNo: "KT9"},
		{Kind: zinc.EvidenceVerified, KtmbBookingNo: "KB1", KtmbTicketNo: "KT1", Time: featTrain}}
	e := newFenv(t, s)
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 1 || s.forms[0]["attemptId"] != featAttempt || s.forms[0]["time"] != featTrain || s.forms[0]["payToken"] != "" {
		t.Fatalf("complete with the item's attempt and the train, never the grant token: %v", s.forms)
	}
	if !strings.Contains(s.forms[0]["query"], "bookingNo=KB1") || !strings.Contains(s.forms[0]["query"], "ticketNo=KT1") {
		t.Errorf("the verified record's numbers, not the observed one: %v", s.forms[0]["query"])
	}
	e.neverCycle(t)
	if len(s.parked) != 0 {
		t.Errorf("completed, not parked")
	}
}

// the buyer's evidence write failed: the item carries train + numbers + token; the recoverer writes
// the verified evidence (as the grant holder) and completes
func TestFencedEvidencePendingItemWritesEvidenceThenCompletes(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken, dto.EvidencePending = "KB1", "KT1", "tok-1", true
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceVerified || s.evPosts[0].KtmbBookingNo != "KB1" || s.evPosts[0].Time != featTrain {
		t.Fatalf("verified evidence first: %+v", s.evPosts)
	}
	if !strings.Contains(s.evQuery[0], "attemptId="+featAttempt) || !strings.Contains(s.evQuery[0], "payToken=tok-1") {
		t.Errorf("as the grant holder: %v", s.evQuery)
	}
	if len(s.forms) != 1 || s.forms[0]["attemptId"] != featAttempt {
		t.Fatalf("then complete: %v", s.forms)
	}
	// the write fails: nothing completes, the item is retried
	s2 := fencedStub()
	s2.evidencePut = 500
	e2 := newFenv(t, s2)
	if _, err := e2.c.processItem(context.Background(), dto); err == nil || len(s2.forms) != 0 {
		t.Fatalf("a failed evidence write is retried, never completes: err=%v forms=%v", err, s2.forms)
	}
}

// numbers WITHOUT the grant token are a Redis-only link: an observation, parked
func TestFencedNumbersWithoutTokenAreObservedAndParked(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceObserved || strings.Contains(s.evQuery[0], "payToken") {
		t.Fatalf("observed evidence, no token: %+v %v", s.evPosts, s.evQuery)
	}
	if len(s.forms) != 0 || len(s.parked) != 1 || s.expected[0] != "Recovering" {
		t.Fatalf("parked, never completed: forms=%v parked=%v %v", s.forms, s.parked, s.expected)
	}
	e.neverCycle(t)
	// the evidence must be durable BEFORE the park
	idxEv, idxPark := indexOfCall(s, "POST /machine/attempt-evidence/"), indexOfCall(s, "POST /manual-intervention/")
	if idxEv < 0 || idxPark < 0 || idxEv > idxPark {
		t.Errorf("evidence first, then park: %v", s.calls)
	}
}

func indexOfCall(s *fstub, sub string) int {
	for i, c := range s.calls {
		if strings.Contains(c, sub) {
			return i
		}
	}
	return -1
}

// found ticket + the buyer's own link for THIS attempt + the attempt's grant token: positive ownership
func TestFencedFoundTicketWithPositiveOwnershipCompletes(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceVerified || !strings.Contains(s.evQuery[0], "payToken=tok-9") {
		t.Fatalf("verified evidence with the buyer's token: %+v %v", s.evPosts, s.evQuery)
	}
	if len(s.forms) != 1 || s.forms[0]["attemptId"] != featAttempt || s.forms[0]["time"] != featTrain {
		t.Fatalf("completed with the item's attempt id: %v", s.forms)
	}
	e.neverCycle(t)
}

// a link WITHOUT the grant token does not count (Redis-only booking-number link)
func TestFencedFoundTicketWithLinkButNoTokenIsParked(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 0 || len(s.parked) != 1 || len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceObserved {
		t.Fatalf("observed + parked: forms=%v parked=%v ev=%+v", s.forms, s.parked, s.evPosts)
	}
	e.neverCycle(t)
}

// a passport-and-train match with no link at all is not enough
func TestFencedFoundTicketWithoutAnyLinkIsParked(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 0 || len(s.parked) != 1 {
		t.Fatalf("%v %v", s.forms, s.parked)
	}
	e.neverCycle(t)
}

// the ticket on our account is recorded on ANOTHER booking: observed + manual intervention
func TestFencedTicketOnAnotherBookingIsParkedNeverDuplicated(t *testing.T) {
	s := fencedStub()
	other := "Completed"
	bn := "KB1"
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, "99999999-2222-4333-8444-555555555555"), Status: &other, BookingNo: &bn}}
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 0 || len(s.parked) != 1 || len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceObserved {
		t.Fatalf("forms=%v parked=%v ev=%+v", s.forms, s.parked, s.evPosts)
	}
	e.neverCycle(t) // markDuplicate is what ordinary rows get here
}

// a miss inside the grace waits; a miss after it parks. Never recycle, never duplicate.
func TestFencedMissWaitsOutTheGraceThenParks(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	// the item claims a fresh uncertainty, but zinc says the fence began 2 hours ago (grace 60 min):
	// the earlier time wins, so the miss parks instead of waiting
	fresh := featDto()
	fresh.UncertainAt = time.Now().UTC().Format(time.RFC3339)
	if _, err := e.c.processItem(context.Background(), fresh); err != nil {
		t.Fatal(err)
	}
	if len(s.parked) != 1 || s.expected[0] != "Recovering" {
		t.Fatalf("parked=%v %v", s.parked, s.expected)
	}
	e.neverCycle(t)

	// inside the grace (the fence is 2h old, the grace 24h): the item waits
	s2 := fencedStub()
	e2 := newFenv(t, s2)
	e2.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e2.c.config.UncertainGraceMinutes = 24 * 60 // longer than the 2h-old fence
	var wait *uncertainWaitError
	_, err := e2.c.processItem(context.Background(), featDto())
	if !errors.As(err, &wait) || len(s2.parked) != 0 {
		t.Fatalf("inside the grace the item waits: err=%v parked=%v", err, s2.parked)
	}
	e2.neverCycle(t)
}

// an inconclusive scan retries; it never parks, recycles or completes
func TestFencedInconclusiveScanRetries(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return nil, errors.New("blank list")
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err == nil {
		t.Fatal("must retry")
	}
	if len(s.parked) != 0 || len(s.forms) != 0 {
		t.Fatalf("%v %v", s.parked, s.forms)
	}
	e.neverCycle(t)
}

// a departed train cannot be scanned: a human decides
func TestFencedDepartedTrainParks(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	dto := featDto()
	dto.Date = "01-01-2020"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.parked) != 1 {
		t.Fatalf("%v", s.parked)
	}
	e.neverCycle(t)
}

// a fenced row still in Buying (the buyer died after Pay) is driven to Recovering first
func TestFencedBuyingRowIsMovedToRecoveringThenParked(t *testing.T) {
	s := fencedStub()
	s.status = "Buying"
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 1
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if s.count("POST /recovering/") != 1 || len(s.parked) != 1 {
		t.Fatalf("%v", s.calls)
	}
	e.neverCycle(t)
}

// ---------------------------------------------------------------- unfenced + ordinary

// an UNFENCED feature row follows today's rules (no Pay reached KTMB)
func TestUnfencedFeatureRowKeepsTheLegacyPath(t *testing.T) {
	s := &fstub{status: "Recovering", attemptID: featAttempt, feature: true, payStarted: false}
	mux := s.handler()
	var recycled int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "recover-revert") {
			recycled++
			_, _ = w.Write([]byte(`{}`))
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer srv.Close()
	s.t = t
	e := newFenv(t, s)
	zc, _ := zinc.NewClient(srv.URL)
	e.c.zinc = zc
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	dto := featDto()
	dto.Uncertain, dto.UncertainAt = false, ""
	_ = attempt.MarkNoPay(context.Background(), e.rc, testBookingId, featAttempt)
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if recycled != 1 {
		t.Fatalf("an unfenced row recycles as today: recycled=%d %v", recycled, s.calls)
	}
}

// an ordinary row never touches the evidence endpoints
func TestOrdinaryRowNeverTouchesEvidence(t *testing.T) {
	s := &fstub{status: "Completed", attemptID: featAttempt}
	e := newFenv(t, s)
	dto := featDto()
	dto.Feature = false
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if s.count("attempt-evidence") != 0 {
		t.Fatalf("ordinary rows: unchanged: %v", s.calls)
	}
}

// ---------------------------------------------------------------- late proof before a terminal drop

func TestTerminalFeatureRowRecordsEvidenceBeforeTheDrop(t *testing.T) {
	for _, st := range []string{"Completed", "Terminated", "Refunded", "RequireManualIntervention", "Cancelled"} {
		s := &fstub{status: st, attemptID: featAttempt, feature: true, payStarted: true}
		e := newFenv(t, s)
		dto := featDto()
		dto.BookingNo, dto.TicketNo, dto.PayToken = "KB1", "KT1", "tok"
		if _, err := e.c.processItem(context.Background(), dto); err != nil {
			t.Fatalf("%s: %v", st, err)
		}
		if len(s.evPosts) != 1 || s.evPosts[0].KtmbBookingNo != "KB1" || s.evPosts[0].Kind != zinc.EvidenceVerified {
			t.Fatalf("%s: the grant holder's late proof is recorded first: %+v", st, s.evPosts)
		}
		if len(s.parked) != 0 || len(s.forms) != 0 {
			t.Fatalf("%s: nothing else moves: %v %v", st, s.parked, s.forms)
		}
	}
}

// if the evidence cannot be recorded the item is NOT dropped
func TestTerminalFeatureRowKeepsTheItemWhenEvidenceFails(t *testing.T) {
	s := &fstub{status: "Completed", attemptID: featAttempt, feature: true, payStarted: true, evidencePut: 500}
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	if _, err := e.c.processItem(context.Background(), dto); err == nil {
		t.Fatal("the item must be retried, not dropped, while zinc does not hold its evidence")
	}
	// numbers-free items have nothing to record
	s2 := &fstub{status: "Completed", attemptID: featAttempt, feature: true, payStarted: true}
	e2 := newFenv(t, s2)
	if _, err := e2.c.processItem(context.Background(), featDto()); err != nil || len(s2.evPosts) != 0 {
		t.Fatalf("err=%v ev=%v", err, s2.evPosts)
	}
}

// a ticket of an OLDER attempt: recorded as observed (its token cannot be the live grant), then dropped
func TestStaleAttemptFeatureItemRecordsObservedEvidence(t *testing.T) {
	s := &fstub{status: "Recovering", attemptID: "99999999-2222-4333-8444-555555555555", feature: true, payStarted: true}
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken = "KB1", "KT1", "old-tok"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceObserved || strings.Contains(s.evQuery[0], "payToken") ||
		!strings.Contains(s.evQuery[0], "attemptId="+featAttempt) {
		t.Fatalf("%+v %v", s.evPosts, s.evQuery)
	}
	if len(s.forms) != 0 || len(s.parked) != 0 {
		t.Fatalf("a late ticket never moves the live attempt: %v %v", s.forms, s.parked)
	}
}

// an item flagged feature whose booking cannot be read is retried, never handled blind
func TestFeatureItemWithUnreadableMachineBookingRetries(t *testing.T) {
	s := fencedStub()
	s.machineMiss = true
	e := newFenv(t, s)
	if _, err := e.c.processItem(context.Background(), featDto()); err == nil {
		t.Fatal("must retry")
	}
	if len(s.parked)+len(s.forms) != 0 {
		t.Fatal("nothing may move")
	}
}

// ---------------------------------------------------------------- the leased queue

func (e *fenv) enqueue(t *testing.T, dto lib.RecoverDto) {
	t.Helper()
	if err := e.c.enqueueFeature(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
}

func TestDrainFeatureAcksOnlyAfterZincCommitted(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 1 // the 2h-old fence is past it: a miss parks
	e.enqueue(t, featDto())
	q := e.c.featureQueue()
	handled, err := e.c.DrainFeature(context.Background())
	if err != nil || !handled[testBookingId] {
		t.Fatalf("err=%v handled=%v", err, handled)
	}
	if len(s.parked) != 1 {
		t.Fatalf("zinc committed the transition: %v", s.parked)
	}
	if has, _ := q.Has(context.Background(), testBookingId, featAttempt); has {
		t.Fatal("acked once zinc committed")
	}
	if n, _ := q.Len(context.Background()); n != 0 {
		t.Fatal("queue empty")
	}
}

// zinc refuses: the item stays (nack), counts an attempt; nothing is lost
func TestDrainFeatureKeepsTheItemWhenZincFails(t *testing.T) {
	s := fencedStub()
	s.manualCode = 500
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 1
	e.c.config.FeatureMaxAttempts = 10
	e.enqueue(t, featDto())
	if _, err := e.c.DrainFeature(context.Background()); err != nil {
		t.Fatal(err)
	}
	q := e.c.featureQueue()
	if has, _ := q.Has(context.Background(), testBookingId, featAttempt); !has {
		t.Fatal("not acknowledged: zinc did not commit")
	}
	it, _ := q.Claim(context.Background(), time.Now(), time.Minute)
	if it == nil || it.Attempts != 1 {
		t.Fatalf("one failed attempt counted: %+v", it)
	}
}

// waiting out the grace costs nothing
func TestDrainFeatureWaitCostsNoAttempt(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 24 * 60
	e.enqueue(t, featDto())
	for i := 0; i < 4; i++ {
		_, _ = e.c.DrainFeature(context.Background())
	}
	it, _ := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute)
	if it == nil || it.Attempts != 0 || len(s.parked) != 0 {
		t.Fatalf("%+v parked=%v", it, s.parked)
	}
}

// a worker that died between claim and the zinc commit loses nothing: another worker reclaims
func TestDrainFeatureReclaimsADeadWorkersClaim(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 1
	e.enqueue(t, featDto())
	q := e.c.featureQueue()
	// worker A claims an hour ago and dies
	if it, err := q.Claim(context.Background(), time.Now().Add(-time.Hour), time.Minute); err != nil || it == nil {
		t.Fatalf("%v %v", it, err)
	}
	if n, _ := q.Len(context.Background()); n != 0 {
		t.Fatal("claimed")
	}
	if _, err := e.c.DrainFeature(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.parked) != 1 {
		t.Fatalf("the reclaimed item must be processed: %v", s.calls)
	}
	if has, _ := q.Has(context.Background(), testBookingId, featAttempt); has {
		t.Fatal("and acknowledged")
	}
}

// retry exhaustion: the robot's own safe end is parking; when even that fails the item is dead-lettered
func TestDrainFeatureDeadLettersAfterTheRetryBudget(t *testing.T) {
	s := fencedStub()
	s.manualCode = 500 // zinc never accepts the park
	var logs strings.Builder
	e := newFenv(t, s)
	l := zerolog.New(&logs)
	e.c.logger = &l
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 1
	e.c.config.FeatureMaxAttempts = 2
	e.enqueue(t, featDto())
	for i := 0; i < 3; i++ {
		_, _ = e.c.DrainFeature(context.Background())
	}
	q := e.c.featureQueue()
	dead, _ := q.Dead(context.Background())
	if len(dead) != 1 || dead[0].BookingID != testBookingId {
		t.Fatalf("dead-lettered after the budget: %+v", dead)
	}
	if !strings.Contains(logs.String(), "feature_recover_dead_letter") {
		t.Errorf("an alert must be raised: %s", logs.String())
	}
	if has, _ := q.Has(context.Background(), testBookingId, featAttempt); has {
		t.Error("a dead letter no longer blocks the sweeps")
	}
}

// the last attempt parks the row for a human when zinc allows it (no dead letter then)
func TestDrainFeatureLastAttemptParksInsteadOfDeadLettering(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	calls := 0
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		calls++
		return nil, errors.New("blank list") // keeps failing
	}
	e.c.config.FeatureMaxAttempts = 2
	e.enqueue(t, featDto())
	for i := 0; i < 3; i++ {
		_, _ = e.c.DrainFeature(context.Background())
	}
	if len(s.parked) != 1 {
		t.Fatalf("the exhausted item parks the row for manual intervention: %v %v", s.parked, s.calls)
	}
	if dead, _ := e.c.featureQueue().Dead(context.Background()); len(dead) != 0 {
		t.Fatalf("parked, not dead-lettered: %+v", dead)
	}
	e.neverCycle(t)
}

// the sweep defers to a queued or claimed feature item of the same booking
func TestSweepDefersToQueuedFeatureItems(t *testing.T) {
	st := "Recovering"
	s := fencedStub()
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, testBookingId), Status: &st, PaymentAttemptId: uuidOf(t, featAttempt)}}
	e := newFenv(t, s)
	// the list endpoint (GET /Booking) answers the Recovering list for this stub
	e.c.config.StuckBuyingMinutes = 15
	e.enqueue(t, featDto())
	if err := e.c.Sweep(context.Background(), map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	if s.count("/machine/booking/") != 0 || s.count("/machine/attempt-evidence/") != 0 {
		t.Fatalf("the sweep must leave a queued item alone: %v", s.calls)
	}
	// once the item is gone the sweep processes the row itself
	it, _ := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute)
	_, _ = e.c.featureQueue().Ack(context.Background(), it)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	e.c.config.UncertainGraceMinutes = 1
	if err := e.c.Sweep(context.Background(), map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	if s.count("/machine/booking/") == 0 {
		t.Fatalf("the sweep takes over once nothing is queued: %v", s.calls)
	}
}

// an item that fails in the sweep is requeued on the FEATURE queue, not the plain one
func TestRequeueRoutesFeatureItemsToTheFeatureQueue(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.requeueItem(context.Background(), featDto(), false)
	if has, _ := e.c.featureQueue().Has(context.Background(), testBookingId, featAttempt); !has {
		t.Fatal("feature queue")
	}
	if n, _ := e.rc.LLen(context.Background(), "recover").Result(); n != 0 {
		t.Fatalf("plain queue must stay empty: %d", n)
	}
}

// numbers + the grant token from the buyer, zinc holds no verified record (it parked after a complete
// outage, evidence flag unset): the recoverer still records it as the grant holder before completing
func TestFencedItemWithNumbersAndTokenWritesTheMissingEvidence(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken = "KB1", "KT1", "tok-2"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceVerified || len(s.forms) != 1 {
		t.Fatalf("ev=%+v forms=%v", s.evPosts, s.forms)
	}
	e.neverCycle(t)
}

// stale evidence keeps the item's own train: zinc's Time moved to the newer attempt
func TestStaleEvidenceKeepsTheItemsOwnTrain(t *testing.T) {
	s := &fstub{status: "Recovering", attemptID: "99999999-2222-4333-8444-555555555555", feature: true, payStarted: true}
	e := newFenv(t, s) // the machine read says attempt B at 08:30:00 (stub)
	dto := featDto()   // attempt A, its train is 07:15
	dto.Time = "07:15:00"
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Time != "07:15:00" || !strings.Contains(s.evQuery[0], "attemptId="+featAttempt) {
		t.Fatalf("evidence must carry attempt A and its own train: %+v %v", s.evPosts, s.evQuery)
	}
}

// ---------------------------------------------------------------- review round

// an item that carries ticket identifiers is never acknowledged on a park or a terminal/404 read when
// the evidence could not be written: it dead-letters WITH its payload instead
func TestExhaustedItemWithNumbersIsDeadLetteredNeverParkedAndAcked(t *testing.T) {
	s := fencedStub()
	s.failEvPost = 100 // zinc never commits the evidence
	e := newFenv(t, s)
	e.c.config.FeatureMaxAttempts = 2
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken = "KB1", "KT1", "tok-2"
	e.enqueue(t, dto)
	for i := 0; i < 4; i++ {
		_, _ = e.c.DrainFeature(context.Background())
	}
	dead, _ := e.c.featureQueue().Dead(context.Background())
	if len(dead) != 1 || !strings.Contains(dead[0].Payload, "KT1") {
		t.Fatalf("dead-lettered with its encrypted payload: %+v", dead)
	}
	if len(s.parked) != 0 || len(s.forms) != 0 {
		t.Fatalf("no park/complete may stand in for the lost numbers: %v %v", s.parked, s.forms)
	}
}

func TestFeatureItemWithNumbersIsNotAckedOnA404(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer srv.Close()
	e.c.zinc, _ = zinc.NewClient(srv.URL)
	dto := featDto()
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	if _, err := e.c.processItem(context.Background(), dto); err == nil {
		t.Fatal("a missing booking must not acknowledge the only copy of the numbers")
	}
	// without numbers the legacy drop stays
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatalf("an item without numbers is dropped: %v", err)
	}
}

// a reconstructed item (Feature unset) whose machine read fails is a feature row when the buyer's attempt
// record shows a pay token: retried, never sent down the legacy recycle / duplicate path
func TestReconstructedFeatureItemNeverTakesTheLegacyPathOnAFailedRead(t *testing.T) {
	s := fencedStub()
	s.machineMiss = true
	e := newFenv(t, s)
	e.c.slotAware = true
	if err := attempt.Save(context.Background(), e.rc, testBookingId, featAttempt, "hold", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9"); err != nil {
		t.Fatal(err)
	}
	dto := featDto()
	dto.Feature = false
	if _, err := e.c.processItem(context.Background(), dto); err == nil {
		t.Fatal("must retry")
	}
	e.neverCycle(t)
	if len(s.parked)+len(s.forms) != 0 {
		t.Fatal("nothing may move")
	}
}

// the fence granted between the first read and the Recovering transition is seen on a fresh read
func TestFeatureRowIsReReadAfterTheRecoveringTransition(t *testing.T) {
	s := &fstub{status: "Buying", attemptID: featAttempt, feature: true, fenceOnRecovering: true}
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	dto := featDto()
	dto.Feature = false
	_, _ = e.c.processItem(context.Background(), dto)
	reads := s.count("GET /machine/booking/")
	if reads < 2 {
		t.Fatalf("expected a re-read after recovering: %d (%v)", reads, s.calls)
	}
	e.neverCycle(t)
}

// losing the lease cancels the processing context: the old owner stops acting in zinc
func TestLostLeaseCancelsTheProcessing(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.config.FeatureLeaseSeconds = 3
	e.c.config.UncertainGraceMinutes = 1
	stopped := make(chan struct{})
	started := make(chan struct{})
	e.c.scanFn = func(ctx context.Context, _ time.Time, _, _ string) ([]foundTicket, error) {
		close(started)
		select {
		case <-ctx.Done():
			close(stopped)
			return nil, ctx.Err()
		case <-time.After(20 * time.Second):
			return nil, errors.New("never cancelled")
		}
	}
	e.enqueue(t, featDto())
	go func() { _, _ = e.c.DrainFeature(context.Background()) }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("never started")
	}
	// another worker reclaims: the lease entry disappears from the processing set
	for _, k := range e.rc.Keys(context.Background(), "*processing*").Val() {
		e.rc.Del(context.Background(), k)
	}
	select {
	case <-stopped:
	case <-time.After(8 * time.Second):
		t.Fatal("the lost lease must cancel the work in flight")
	}
}

// the bulk expiry excludes the bookings that have a feature item queued OR claimed (per booking); with none
// the call is unchanged (no exclude parameter)
func TestBulkExpiryExcludesFeatureBookings(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	if err := e.c.ExpireRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.expireQuery) != 1 || s.expireQuery[0] != "" || s.expireBody[0] != "" || s.expireCT[0] != "" {
		t.Fatalf("nothing queued: the call is unchanged (no query, no body): %q %q %q", s.expireQuery, s.expireBody, s.expireCT)
	}
	e.enqueue(t, featDto()) // queued
	other := featDto()
	other.BookingId = "22222222-3333-4444-8555-666666666666"
	e.enqueue(t, other)
	if _, err := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute); err != nil { // one claimed
		t.Fatal(err)
	}
	if err := e.c.ExpireRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.expireQuery[1] != "" {
		t.Fatalf("never body and query together: %q", s.expireQuery[1])
	}
	if s.expireCT[1] != "application/json" {
		t.Fatalf("content type: %q", s.expireCT[1])
	}
	var body struct {
		Exclude []string `json:"exclude"`
	}
	if err := json.Unmarshal([]byte(s.expireBody[1]), &body); err != nil {
		t.Fatal(err, s.expireBody[1])
	}
	if len(body.Exclude) != 2 || body.Exclude[0] != "22222222-3333-4444-8555-666666666666" || body.Exclude[1] != testBookingId {
		t.Fatalf("both bookings, sorted, in ONE call: %v", body.Exclude)
	}
	if s.expireBody[1] != `{"exclude":["22222222-3333-4444-8555-666666666666","`+testBookingId+`"]}` {
		t.Fatalf("exact body shape: %s", s.expireBody[1])
	}
}

// a sweep promotion and a strong item never both exist: EnqueueIfAbsent is atomic
func TestEnqueueIfAbsentDefersToAnExistingItem(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	q := e.c.featureQueue()
	ok, err := q.EnqueueIfAbsent(context.Background(), testBookingId, featAttempt, "a")
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	ok, _ = q.EnqueueIfAbsent(context.Background(), testBookingId, featAttempt, "b")
	if ok {
		t.Fatal("second promotion must defer")
	}
}

// numbers a scan DISCOVERED are stored in the item before the evidence write: a failed write keeps
// them through retries, and the dead letter carries them
func TestDiscoveredNumbersSurviveFailedEvidenceWritesAndDeadLetter(t *testing.T) {
	s := fencedStub()
	s.failEvPost = 1000
	other := "Completed"
	bn := "KB1"
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, "99999999-2222-4333-8444-555555555555"), Status: &other, BookingNo: &bn}}
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	e.c.config.FeatureMaxAttempts = 3
	e.enqueue(t, featDto()) // an item that carries NO numbers
	_, _ = e.c.DrainFeature(context.Background())
	it, err := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute)
	if err != nil || it == nil {
		t.Fatal("the item must be back on the queue", err)
	}
	dto, _ := e.c.encr.DecryptAny(it.Payload)
	if dto.BookingNo != "KB1" || dto.TicketNo != "KT1" || dto.EvidenceKind != zinc.EvidenceObserved || dto.Time != featTrain {
		t.Fatalf("the requeued item must carry the discovered numbers: %+v", dto)
	}
	_, _ = e.c.featureQueue().Nack(context.Background(), it, false, 3)
	for i := 0; i < 4; i++ {
		_, _ = e.c.DrainFeature(context.Background())
	}
	dead, _ := e.c.featureQueue().Dead(context.Background())
	if len(dead) != 1 {
		t.Fatalf("dead-lettered: %+v", dead)
	}
	dd, _ := e.c.encr.DecryptAny(dead[0].Payload)
	if dd.BookingNo != "KB1" || dd.TicketNo != "KT1" {
		t.Fatalf("the dead letter carries the numbers: %+v", dd)
	}
	if len(s.parked) != 0 {
		t.Fatalf("never parked-and-acked with numbers it could not record: %v", s.parked)
	}
}

// a lost lease stops EVERY zinc write of the old owner, finalisation included
func TestLostLeaseSkipsFinalZincWrites(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.config.FeatureLeaseSeconds = 3
	e.c.config.FeatureMaxAttempts = 1 // the very first failure would park the row
	started := make(chan struct{})
	e.c.scanFn = func(ctx context.Context, _ time.Time, _, _ string) ([]foundTicket, error) {
		close(started)
		<-ctx.Done()
		return nil, errors.New("scan interrupted")
	}
	e.enqueue(t, featDto())
	done := make(chan struct{})
	go func() { _, _ = e.c.DrainFeature(context.Background()); close(done) }()
	<-started
	for _, k := range e.rc.Keys(context.Background(), "*processing*").Val() {
		e.rc.Del(context.Background(), k)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the worker must stop")
	}
	if len(s.parked) != 0 || s.count("manual-intervention") != 0 {
		t.Fatalf("no zinc write after the lease was lost: %v", s.calls)
	}
}

// heartbeat ERRORS never keep the work alive past the local expiry
func TestHeartbeatErrorsEndTheWorkAtTheLocalExpiry(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.c.config.FeatureLeaseSeconds = 1
	started := make(chan struct{})
	stopped := make(chan struct{})
	e.c.scanFn = func(ctx context.Context, _ time.Time, _, _ string) ([]foundTicket, error) {
		close(started)
		select {
		case <-ctx.Done():
			close(stopped)
		case <-time.After(15 * time.Second):
		}
		return nil, errors.New("scan interrupted")
	}
	e.enqueue(t, featDto())
	go func() { _, _ = e.c.DrainFeature(context.Background()) }()
	<-started
	e.mr.Close() // redis is gone: every heartbeat errors
	select {
	case <-stopped:
	case <-time.After(8 * time.Second):
		t.Fatal("the local lease expiry must cut the work off")
	}
}

// a reconstructed item (sweep / manual recover) copies the feature identity from the source row
func TestReconstructDtoCopiesTheFeatureIdentity(t *testing.T) {
	st := "Recovering"
	id := uuidOf(t, testBookingId)
	ordinary := zinc.BookingPrincipalRes{Id: *id, Status: &st}
	if ReconstructDto(ordinary).Feature {
		t.Fatal("an ordinary row is not a feature row")
	}
	for name, b := range map[string]zinc.BookingPrincipalRes{
		"slotOptions": {Id: *id, Status: &st, SlotOptions: &[]string{"08:30:00", "09:00:00"}},
		"party":       {Id: *id, Status: &st, PartyId: uuidOf(t, featAttempt)},
	} {
		if !ReconstructDto(b).Feature {
			t.Errorf("%s: a feature row must stay a feature row", name)
		}
	}
}

// ---------------------------------------------------------------- round 3

func holderStub(t *testing.T) *fstub {
	s := fencedStub()
	other := "Completed"
	bn := "KB1"
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, "99999999-2222-4333-8444-555555555555"), Status: &other, BookingNo: &bn}}
	return s
}

// a ticket first discovered on the FINAL retry is never parked-and-acked: the updated payload is dead-lettered
func TestTicketDiscoveredOnTheFinalRetryIsDeadLetteredNeverAcked(t *testing.T) {
	s := holderStub(t)
	s.failEvPost = 1000
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	e.c.config.FeatureMaxAttempts = 1 // the very first failing pass is the final one
	e.enqueue(t, featDto())           // no numbers yet
	_, _ = e.c.DrainFeature(context.Background())
	dead, _ := e.c.featureQueue().Dead(context.Background())
	if len(dead) != 1 {
		t.Fatalf("must be dead-lettered, not acked: %+v", dead)
	}
	dd, _ := e.c.encr.DecryptAny(dead[0].Payload)
	if dd.BookingNo != "KB1" || dd.TicketNo != "KT1" {
		t.Fatalf("the dead letter carries the discovered numbers: %+v", dd)
	}
	if len(s.parked) != 0 {
		t.Fatalf("no park may stand in for the lost numbers: %v", s.parked)
	}
}

// an OBSERVED discovery drops the grant token and is never promoted to verified evidence on a retry
func TestObservedEvidenceNeverBecomesVerified(t *testing.T) {
	s := holderStub(t)
	s.failEvPost = 1 // the first write fails, the retry succeeds
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	dto := featDto()
	dto.PayToken = "tok-held"
	e.enqueue(t, dto)
	_, _ = e.c.DrainFeature(context.Background())
	it, _ := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute)
	got, _ := e.c.encr.DecryptAny(it.Payload)
	if got.PayToken != "" || got.EvidenceKind != zinc.EvidenceObserved {
		t.Fatalf("an observation keeps no token: %+v", got)
	}
	_, _ = e.c.featureQueue().Nack(context.Background(), it, false, 3)
	_, _ = e.c.DrainFeature(context.Background())
	for i, p := range s.evPosts {
		if p.Kind != zinc.EvidenceObserved || strings.Contains(s.evQuery[i], "payToken") {
			t.Fatalf("every write of this item is observed and tokenless: %+v %v", s.evPosts, s.evQuery)
		}
	}
	if len(s.forms) != 0 {
		t.Fatalf("an observed ticket never completes the row: %v", s.forms)
	}
}

// the persisted kind is honoured even if a token is still on the payload (older items)
func TestPersistedObservedKindBlocksVerifiedWrites(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken, dto.EvidenceKind = "KB1", "KT1", "tok", zinc.EvidenceObserved
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceObserved || strings.Contains(s.evQuery[0], "payToken") || len(s.forms) != 0 {
		t.Fatalf("%+v %v %v", s.evPosts, s.evQuery, s.forms)
	}
	// and late proof on a terminal row of the same attempt
	s2 := &fstub{status: "Completed", attemptID: featAttempt, feature: true, payStarted: true}
	e2 := newFenv(t, s2)
	if _, err := e2.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s2.evPosts) != 1 || s2.evPosts[0].Kind != zinc.EvidenceObserved || strings.Contains(s2.evQuery[0], "payToken") {
		t.Fatalf("late proof honours the kind: %+v %v", s2.evPosts, s2.evQuery)
	}
}

// the bulk expiry: a feature-index failure never blocks ordinary expiry when slotAware is off, and skips
// only that tick when it is on; more ids than zinc accepts also skips the tick
func TestBulkExpiryIndexFailureAndLimits(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.rc.Set(context.Background(), "recover-feature:index", "broken", 0) // HGETALL fails
	e.c.slotAware = false
	if err := e.c.ExpireRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.expireQuery) != 1 || s.expireQuery[0] != "" {
		t.Fatalf("slotAware off: ordinary expiry runs, no exclude param: %q", s.expireQuery)
	}
	e.c.slotAware = true
	if err := e.c.ExpireRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.expireQuery) != 1 {
		t.Fatalf("slotAware on and exclusions unknown: skip the tick: %q", s.expireQuery)
	}
	e.rc.Del(context.Background(), "recover-feature:index")
	for i := 0; i < maxExpireExclude+1; i++ {
		e.rc.HSet(context.Background(), "recover-feature:index", fmt.Sprintf("b%04d|a", i), 1)
	}
	if err := e.c.ExpireRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.expireQuery) != 1 {
		t.Fatalf("more than 500 excluded ids: skip the tick: %q", s.expireQuery)
	}
}

// zinc answers 2xx but RECORDS an observation (contested ownership): never complete, park
func TestObservedAnswerToAVerifiedWriteParksNeverCompletes(t *testing.T) {
	s := fencedStub()
	s.evidenceRecorded = zinc.EvidenceObserved
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken = "KB1", "KT1", "tok"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 0 || len(s.parked) != 1 {
		t.Fatalf("park, never complete: forms=%v parked=%v", s.forms, s.parked)
	}
	// a missing / unrecognised kind is neither verified nor committed: the item is RETRIED with its proof
	s2 := fencedStub()
	s2.evidenceRecorded = "none"
	e2 := newFenv(t, s2)
	if _, err := e2.c.processItem(context.Background(), dto); err == nil {
		t.Fatal("an unrecognised kind must be retried, not treated as committed")
	}
	if len(s2.forms) != 0 || len(s2.parked) != 0 {
		t.Fatalf("an unknown kind must neither complete nor park: %v %v", s2.forms, s2.parked)
	}
	e.neverCycle(t)
}

// the scan matched but the slot lookup then FAILS, and the item update FAILS too: the numbers still
// reach the finaliser in memory; nothing is parked and acked, the item is handed back / dead-lettered
func TestDiscoveryWithFailedLookupAndFailedUpdateIsNeverAcked(t *testing.T) {
	s := fencedStub() // its list endpoint (the slot lookup) answers fine; break it below
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	e.c.config.FeatureMaxAttempts = 1 // the failing pass is the final one
	e.c.failPersist = true            // EVERY payload update fails too
	e.enqueue(t, featDto())
	// break the slot lookup: the zinc list answers 500
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/Booking") {
			w.WriteHeader(500)
			return
		}
		s.handler().ServeHTTP(w, r)
	}))
	defer srv.Close()
	e.c.zinc, _ = zinc.NewClient(srv.URL)
	_, _ = e.c.DrainFeature(context.Background())
	if len(s.parked) != 0 {
		t.Fatalf("never parked-and-acked: %v", s.parked)
	}
	q := e.c.featureQueue()
	dead, _ := q.Dead(context.Background())
	if len(dead) != 1 {
		t.Fatalf("dead-lettered: %+v", dead)
	}
	dd, _ := e.c.encr.DecryptAny(dead[0].Payload)
	if dd.BookingNo != "KB1" || dd.TicketNo != "KT1" {
		t.Fatalf("the dead letter carries the numbers found before the lookup failed: %+v", dd)
	}
}

// slotAware off: a >500 feature backlog never stalls ordinary expiry
func TestBulkExpiryRunsWithAHugeBacklogWhenSlotAwareIsOff(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	for i := 0; i <= maxExpireExclude; i++ {
		e.rc.HSet(context.Background(), "recover-feature:index", fmt.Sprintf("b%04d|a", i), 1)
	}
	e.c.slotAware = false
	if err := e.c.ExpireRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.expireBody) != 1 || s.expireBody[0] != "" {
		t.Fatalf("ordinary expiry runs without exclusions: %q", s.expireBody)
	}
}

// the sweep (no queue entry to update) requeues the ENRICHED item, not the pre-scan one
func TestSweepRequeuesTheEnrichedItemAfterAFailedLookup(t *testing.T) {
	st := "Recovering"
	s := fencedStub()
	dir, date, tm, passport := "WToJ", futureDate, featTrain, "E1234567X"
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, testBookingId), Status: &st, PaymentAttemptId: uuidOf(t, featAttempt),
		Direction: &dir, Date: &date, Time: &tm, Passenger: zinc.BookingPassengerRes{PassportNumber: &passport}}}
	e := newFenv(t, s)
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	e.c.config.StuckBuyingMinutes = 15
	// the slot lookup (a list read) fails AFTER the sweep's own list read succeeded
	reads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/Booking") {
			reads++
			if reads > 1 {
				w.WriteHeader(500)
				return
			}
		}
		s.handler().ServeHTTP(w, r)
	}))
	defer srv.Close()
	e.c.zinc, _ = zinc.NewClient(srv.URL)
	_ = e.c.Sweep(context.Background(), map[string]bool{})
	it, _ := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute)
	if it == nil {
		t.Fatalf("the failed item must be requeued on the feature queue: reads=%d calls=%v", reads, s.calls)
	}
	got, _ := e.c.encr.DecryptAny(it.Payload)
	if got.BookingNo != "KB1" || got.TicketNo != "KT1" {
		t.Fatalf("the requeued item carries the discovered numbers: %+v", got)
	}
}

// a feature item that carries numbers is never parked-and-dropped by the plain requeue's attempt cap
func TestRequeueCapNeverDropsAnItemWithNumbers(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	dto := featDto()
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	dto.Attempts = e.c.config.MaxAttempts
	e.c.requeueItem(context.Background(), dto, true)
	if len(s.parked) != 0 {
		t.Fatalf("not parked: %v", s.parked)
	}
	if has, _ := e.c.featureQueue().Has(context.Background(), testBookingId, featAttempt); !has {
		t.Fatal("it goes back to the feature queue")
	}
}

// ---------------------------------------------------------------- round 6: never downgrade real proof

// a transient slot-lookup error must not turn the candidate into an observation: the retry re-runs the
// ownership checks and completes with verified evidence
func TestTransientLookupErrorKeepsTheCandidateUnclassified(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	failLookups := 1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/Booking") && failLookups > 0 {
			failLookups--
			w.WriteHeader(500)
			return
		}
		s.handler().ServeHTTP(w, r)
	}))
	defer srv.Close()
	e.c.zinc, _ = zinc.NewClient(srv.URL)
	e.enqueue(t, featDto())
	_, _ = e.c.DrainFeature(context.Background()) // pass 1: the lookup fails
	it, _ := e.c.featureQueue().Claim(context.Background(), time.Now(), time.Minute)
	if it == nil {
		t.Fatal("requeued")
	}
	got, _ := e.c.encr.DecryptAny(it.Payload)
	if got.EvidenceKind != zinc.EvidenceCandidate || got.BookingNo != "KB1" {
		t.Fatalf("the requeued item holds an UNCLASSIFIED candidate: %+v", got)
	}
	_, _ = e.c.featureQueue().Nack(context.Background(), it, false, 3)
	_, _ = e.c.DrainFeature(context.Background()) // pass 2: ownership is checked again
	if len(s.forms) != 1 || len(s.parked) != 0 {
		t.Fatalf("must complete (verified), not park: forms=%v parked=%v", s.forms, s.parked)
	}
	for i, p := range s.evPosts {
		if p.Kind != zinc.EvidenceVerified || !strings.Contains(s.evQuery[i], "payToken=tok-9") {
			t.Fatalf("only verified writes: %+v %v", s.evPosts, s.evQuery)
		}
	}
}

// the Redis current-attempt pointer is advisory: zinc says this attempt is current, so valid proof is NOT
// downgraded to observed
func TestRedisPointerOfAnotherAttemptDoesNotDowngradeProof(t *testing.T) {
	s := fencedStub() // zinc: the current attempt IS featAttempt
	e := newFenv(t, s)
	_ = attempt.Save(context.Background(), e.rc, testBookingId, "99999999-2222-4333-8444-555555555555", "h", time.Now()) // a delayed older write moved the pointer
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.PayToken = "KB1", "KT1", "tok"
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceVerified || len(s.forms) != 1 {
		t.Fatalf("valid proof stays verified and completes: %+v %v", s.evPosts, s.forms)
	}
	// and when zinc cannot be asked, nothing is downgraded: the pass is retried
	s2 := fencedStub()
	s2.machineMiss = true
	e2 := newFenv(t, s2)
	_ = attempt.Save(context.Background(), e2.rc, testBookingId, "99999999-2222-4333-8444-555555555555", "h", time.Now())
	if _, err := e2.c.processItem(context.Background(), dto); err == nil || len(s2.evPosts) != 0 {
		t.Fatalf("zinc unavailable: retry, no evidence write: %v %+v", err, s2.evPosts)
	}
}

// Save moves the current pointer only forward in time
func TestAttemptSaveIsCompareAndSetByTime(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	now := time.Now()
	_ = attempt.Save(context.Background(), e.rc, testBookingId, "new-attempt", "h", now)
	_ = attempt.Save(context.Background(), e.rc, testBookingId, "old-attempt", "h", now.Add(-time.Minute)) // delayed
	cur, ok, _ := attempt.Get(context.Background(), e.rc, testBookingId, "")
	if !ok || cur.AttemptId != "new-attempt" {
		t.Fatalf("a delayed older Save must not move the pointer: %+v", cur)
	}
	if rec, ok, _ := attempt.Get(context.Background(), e.rc, testBookingId, "old-attempt"); !ok || rec.AttemptId != "old-attempt" {
		t.Fatal("the older record is still written")
	}
}

// a foreign/cancelled ticket recorded on another booking never masks the live ticket tied to THIS attempt
func TestForeignTicketDoesNotMaskTheLinkedLiveTicket(t *testing.T) {
	s := holderStub(t) // KB1 is recorded on another booking in this stub; use KBX as the foreign one instead
	other := "Completed"
	bx := "KBX"
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, "99999999-2222-4333-8444-555555555555"), Status: &other, BookingNo: &bx}}
	e := newFenv(t, s)
	e.c.printTicket = printer(map[string]string{"KB1": livePDF, "KBX": livePDF})
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KBX", TicketNo: "KTX"}, {BookingNo: "KB1", TicketNo: "KT1"}}, nil // the foreign one first
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 1 || !strings.Contains(s.forms[0]["query"], "bookingNo=KB1") {
		t.Fatalf("the live linked ticket completes: forms=%v parked=%v ev=%+v", s.forms, s.parked, s.evPosts)
	}
	if len(s.parked) != 0 {
		t.Fatalf("not parked on the unrelated match: %v", s.parked)
	}
}

// a failed feature enqueue during a sweep keeps the enriched item in the pay-intent outbox
func TestFailedFeatureEnqueueFallsBackToTheOutbox(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.rc.Set(context.Background(), "recover-feature", "not-a-list", 0)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.EvidenceKind = "KB1", "KT1", zinc.EvidenceCandidate
	e.c.requeueItem(context.Background(), dto, false)
	members, _ := e.rc.ZRange(context.Background(), payintent.DefaultQueue, 0, -1).Result()
	if len(members) != 1 {
		t.Fatalf("the enriched item must be kept in the outbox: %v", members)
	}
	got, _ := e.c.encr.DecryptAny(members[0])
	if got.BookingNo != "KB1" || got.EvidenceKind != zinc.EvidenceCandidate {
		t.Fatalf("%+v", got)
	}
}

// ---------------------------------------------------------------- round 7

func linkedLiveEnv(t *testing.T) (*fenv, *fstub) {
	s := fencedStub()
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KB1", TicketNo: "KT1"}}, nil
	}
	return e, s
}

// a transient Redis READ error is not "no token / no link": nothing is classified, the pass retries, and
// the next pass (Redis back) completes with verified evidence
func TestRedisReadErrorNeverClassifiesALiveLinkedTicketAsObserved(t *testing.T) {
	e, s := linkedLiveEnv(t)
	// the attempt hash cannot be read (WRONGTYPE), then it is restored
	e.rc.Del(context.Background(), "attempt:"+testBookingId)
	e.rc.Set(context.Background(), "attempt:"+testBookingId, "broken", 0)
	if _, err := e.c.processItem(context.Background(), featDto()); err == nil {
		t.Fatal("a failed read must retry")
	}
	if len(s.evPosts) != 0 || len(s.parked) != 0 || len(s.forms) != 0 {
		t.Fatalf("nothing may be classified or written on a read error: ev=%+v parked=%v forms=%v", s.evPosts, s.parked, s.forms)
	}
	e.rc.Del(context.Background(), "attempt:"+testBookingId)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	if _, err := e.c.processItem(context.Background(), featDto()); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 1 || len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceVerified {
		t.Fatalf("verified completion after the retry: %+v %v", s.evPosts, s.forms)
	}
}

// a PARTIAL scan that surfaced only a foreign ticket never parks: retry (the page with this attempt's live
// ticket may be missing)
func TestPartialScanNeverParksOnForeignEvidence(t *testing.T) {
	s := fencedStub()
	other := "Completed"
	bx := "KBX"
	s.slot = []zinc.BookingPrincipalRes{{Id: *uuidOf(t, "99999999-2222-4333-8444-555555555555"), Status: &other, BookingNo: &bx}}
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		return []foundTicket{{BookingNo: "KBX", TicketNo: "KTX"}}, errors.New("page 2 failed")
	}
	if _, err := e.c.processItem(context.Background(), featDto()); err == nil {
		t.Fatal("an incomplete scan must retry")
	}
	if len(s.evPosts) != 0 || len(s.parked) != 0 {
		t.Fatalf("no evidence, no park on an incomplete scan: %+v %v", s.evPosts, s.parked)
	}
}

// both the feature queue and the outbox fail: the enriched item is kept in memory and retried next tick
func TestFailedRequeueEverywhereIsKeptInMemoryAndRetried(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	e.rc.Set(context.Background(), "recover-feature", "x", 0)
	e.rc.Set(context.Background(), payintent.DefaultQueue, "x", 0)
	dto := featDto()
	dto.BookingNo, dto.TicketNo, dto.EvidenceKind = "KB1", "KT1", zinc.EvidenceCandidate
	e.c.requeueItem(context.Background(), dto, false)
	if _, ok := e.c.pendingFor(dto); !ok {
		t.Fatal("the enriched item must be kept in memory")
	}
	// the sweep uses it instead of a bare reconstruction
	p, _ := e.c.pendingFor(lib.RecoverDto{BookingId: testBookingId, AttemptId: featAttempt})
	if p.BookingNo != "KB1" {
		t.Fatalf("%+v", p)
	}
	// Redis recovers: the next tick moves it onto the feature queue
	e.rc.Del(context.Background(), "recover-feature")
	e.rc.Del(context.Background(), payintent.DefaultQueue)
	e.c.flushPendingFeature(context.Background())
	if has, _ := e.c.featureQueue().Has(context.Background(), testBookingId, featAttempt); !has {
		t.Fatal("flushed onto the queue")
	}
	if _, ok := e.c.pendingFor(dto); ok {
		t.Fatal("no longer pending")
	}
}

// ---------------------------------------------------------------- round 8

// scan proved a live linked ticket, then the payload update, the zinc evidence POST AND the Nack all fail:
// the proof still survives (queue / outbox / memory), the original entry is not the only record
func TestProofSurvivesWhenUpdateEvidenceAndNackAllFail(t *testing.T) {
	e, s := linkedLiveEnv(t)
	s.failEvPost = 1000
	e.c.failPersist = true
	e.rc.Set(context.Background(), "recover-feature:dead", "broken", 0) // every Nack fails (dead-letter key unusable)
	e.enqueue(t, featDto())
	// the dead key breaks Enqueue? it does not: only Nack/Reclaim validate it
	_, _ = e.c.DrainFeature(context.Background())
	// the discovered ticket is held somewhere durable: a NEW queue entry carrying the numbers and the token
	found := false
	q := e.c.featureQueue()
	for i := 0; i < 5; i++ {
		it, _ := q.Claim(context.Background(), time.Now(), time.Minute)
		if it == nil {
			break
		}
		if d, _ := e.c.encr.DecryptAny(it.Payload); d.BookingNo == "KB1" && d.TicketNo == "KT1" {
			found = d.PayToken == "tok-9" && d.EvidenceKind == zinc.EvidenceVerified
		}
	}
	if !found {
		members, _ := e.rc.ZRange(context.Background(), payintent.DefaultQueue, 0, -1).Result()
		_, inMem := e.c.pendingFor(lib.RecoverDto{BookingId: testBookingId, AttemptId: featAttempt})
		if len(members) == 0 && !inMem {
			t.Fatal("the proven ticket must be kept in the queue, the outbox or memory")
		}
	}
	if len(s.parked) != 0 {
		t.Fatalf("never parked: %v", s.parked)
	}
}

// after departure a saved candidate is still verified BY ID (link + token + printable) and completed
func TestDepartedCandidateIsVerifiedByIdAndCompleted(t *testing.T) {
	s := fencedStub()
	e := newFenv(t, s)
	_ = attempt.MarkBooked(context.Background(), e.rc, testBookingId, featAttempt, "KB1")
	_ = attempt.MarkPayToken(context.Background(), e.rc, testBookingId, featAttempt, "tok-9")
	e.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) {
		t.Error("no scan after departure")
		return nil, nil
	}
	dto := featDto()
	dto.Date = "01-01-2020" // departed
	dto.BookingNo, dto.TicketNo, dto.EvidenceKind = "KB1", "KT1", zinc.EvidenceCandidate
	if _, err := e.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s.forms) != 1 || len(s.evPosts) != 1 || s.evPosts[0].Kind != zinc.EvidenceVerified {
		t.Fatalf("a proven candidate completes verified: %+v %v parked=%v", s.evPosts, s.forms, s.parked)
	}
	// an unproven one is recorded observed and parked, never lost
	s2 := fencedStub()
	e2 := newFenv(t, s2)
	e2.c.scanFn = func(context.Context, time.Time, string, string) ([]foundTicket, error) { return nil, nil }
	if _, err := e2.c.processItem(context.Background(), dto); err != nil {
		t.Fatal(err)
	}
	if len(s2.forms) != 0 || len(s2.parked) != 1 || len(s2.evPosts) != 1 || s2.evPosts[0].Kind != zinc.EvidenceObserved {
		t.Fatalf("%+v %v %v", s2.evPosts, s2.forms, s2.parked)
	}
}

// slotAware off: an ORDINARY card item with its identifiers, machine read failing AND the attempt record
// unreadable, takes today's legacy path (completes from its identifiers)
func TestOrdinaryItemWithSlotAwareOffIsUntouchedByTheFeatureChecks(t *testing.T) {
	s := &fstub{status: "Recovering", attemptID: featAttempt}
	s.machineMiss = true
	e := newFenv(t, s)
	e.rc.Set(context.Background(), "attempt:"+testBookingId, "broken", 0)
	e.c.slotAware = false
	dto := featDto()
	dto.Feature, dto.Uncertain = false, false
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	_, err := e.c.processItem(context.Background(), dto)
	var classify *classifyRetryError
	if errors.As(err, &classify) {
		t.Fatalf("slotAware off must never reach the classification retry: %v", err)
	}
	if s.count("/machine/attempt-evidence/") != 0 {
		t.Fatalf("an ordinary row never touches evidence: %v", s.calls)
	}
}

// slotAware on: the unclassifiable item keeps its identifiers and spends no attempt, however many retries
func TestUnclassifiableItemSpendsNoAttemptAndIsNeverParkedAtTheCap(t *testing.T) {
	s := &fstub{status: "Recovering", attemptID: featAttempt}
	s.machineMiss = true
	e := newFenv(t, s)
	e.rc.Set(context.Background(), "attempt:"+testBookingId, "broken", 0)
	e.c.slotAware = true
	e.c.config.QueueName = "recover"
	dto := featDto()
	dto.Feature, dto.Uncertain = false, false
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	dto.Attempts = e.c.config.MaxAttempts // already at the cap
	resolved, err := e.c.processItem(context.Background(), dto)
	if err == nil {
		t.Fatal("must retry")
	}
	e.c.requeueAfter(context.Background(), resolved, err, "x")
	if len(s.parked) != 0 {
		t.Fatalf("never parked at the cap: %v", s.parked)
	}
	n, _ := e.rc.LLen(context.Background(), "recover").Result()
	if n != 1 {
		t.Fatalf("the item is back on the queue with its identifiers: %d", n)
	}
}

// ---------------------------------------------------------------- round 9

// the hand-back fallback stored an enriched copy: when Redis recovers and the numberless original
// resurfaces it is acknowledged (not worked, not dead-lettered, no alert)
func TestSupersededOriginalIsAckedAfterTheCopyIsStored(t *testing.T) {
	e, s := linkedLiveEnv(t)
	s.failEvPost = 1
	e.c.failPersist = true
	e.rc.Set(context.Background(), "recover-feature:dead", "broken", 0) // Nack fails, enqueue still works
	var logs strings.Builder
	l := zerolog.New(&logs)
	e.c.logger = &l
	e.c.config.FeatureMaxAttempts = 1
	e.enqueue(t, featDto())
	_, _ = e.c.DrainFeature(context.Background())
	// Redis recovers; the dead worker's claim expires
	e.rc.Del(context.Background(), "recover-feature:dead")
	for _, k := range e.rc.ZRangeWithScores(context.Background(), "recover-feature:processing", 0, -1).Val() {
		e.rc.ZAdd(context.Background(), "recover-feature:processing", redis.Z{Score: 1, Member: k.Member})
	}
	e.c.failPersist = false
	_, _ = e.c.DrainFeature(context.Background())
	_, _ = e.c.DrainFeature(context.Background())
	q := e.c.featureQueue()
	if dead, _ := q.Dead(context.Background()); len(dead) != 0 {
		t.Fatalf("the superseded original must not sit in the dead letters: %+v", dead)
	}
	if strings.Contains(logs.String(), "feature_recover_dead_letter") {
		t.Fatalf("no misleading dead-letter alert: %s", logs.String())
	}
	if has, _ := q.Has(context.Background(), testBookingId, featAttempt); has {
		t.Fatal("both the copy and the original are settled")
	}
	if len(s.forms) != 1 {
		t.Fatalf("the enriched copy completed the booking once: %v", s.forms)
	}
}

// a booking that can never be classified alerts feature_classify_stuck after N retries, still never parks
func TestClassifyStuckAlertsWithoutParking(t *testing.T) {
	s := &fstub{status: "Recovering", attemptID: featAttempt}
	s.machineMiss = true
	e := newFenv(t, s)
	e.rc.Set(context.Background(), "attempt:"+testBookingId, "broken", 0)
	e.c.slotAware = true
	e.c.config.QueueName = "recover"
	var logs strings.Builder
	l := zerolog.New(&logs)
	e.c.logger = &l
	dto := featDto()
	dto.Feature, dto.Uncertain = false, false
	dto.BookingNo, dto.TicketNo = "KB1", "KT1"
	for i := 0; i < classifyStuckRetries-1; i++ {
		resolved, err := e.c.processItem(context.Background(), dto)
		e.c.requeueAfter(context.Background(), resolved, err, "x")
	}
	if strings.Contains(logs.String(), "feature_classify_stuck") {
		t.Fatal("not yet")
	}
	resolved, err := e.c.processItem(context.Background(), dto)
	e.c.requeueAfter(context.Background(), resolved, err, "x")
	if !strings.Contains(logs.String(), "feature_classify_stuck") {
		t.Fatalf("the stuck alert must fire at %d retries", classifyStuckRetries)
	}
	if len(s.parked) != 0 {
		t.Fatalf("still never parked: %v", s.parked)
	}
}
