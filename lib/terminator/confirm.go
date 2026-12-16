package terminator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// confirmedKey is the STATE-cache hash of cancellations KTMB confirmed and zinc has
// not yet acknowledged: bookingId -> confirmation. It is the durable proof that the
// cancel already ran, so a retry reports it and NEVER cancels again. It lives on the
// non-evicting STATE cache: losing it would either strand a refund (never reported)
// or re-run a cancel.
const confirmedKey = "nitrite.tin:terminator:cancel-confirmed"

// attemptIDPattern is the id zinc accepts (1-64 chars of A-Za-z0-9_-)
var attemptIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Phases of a termination, durable in STATE. The record is written BEFORE KTMB is
// touched, so a crash, a lost reply or an evicted queue message always leaves the
// work (and what is known about it) to resume from.
const (
	PhaseStarted    = "started"    // nothing sent to KTMB yet (or KTMB definitively refused)
	PhaseCancelling = "cancelling" // the KTMB cancel was sent: its outcome may be unknown
	PhaseConfirmed  = "confirmed"  // KTMB confirmed the cancel; the report to zinc is outstanding
)

// Confirmation is the durable record of one termination: from the moment it is
// claimed until zinc acknowledges the KTMB cancellation
type Confirmation struct {
	RunId     string    `json:"runId"`
	BookingNo string    `json:"bookingNo,omitempty"`
	TicketNo  string    `json:"ticketNo,omitempty"`
	Phase     string    `json:"phase"`
	Attempts  int       `json:"attempts,omitempty"`
	LastTry   time.Time `json:"lastTry,omitempty"`
	// SentAt: when the KTMB cancel was last sent. A cancel that may still be in flight is
	// not repeated until it has had time to land, even if KTMB still shows the ticket active.
	SentAt time.Time `json:"sentAt,omitempty"`
	At     time.Time `json:"at"`
	// Rejected: zinc refused it permanently (unknown booking / invalid id). It is kept,
	// never retried, so the cancel is still never re-run, and it needs a human.
	Rejected bool `json:"rejected,omitempty"`
	// Acked: zinc acknowledged it. The record is KEPT (never deleted): it is the proof
	// that the cancel already ran, so a later duplicate termination message cannot
	// re-run it. It is excluded from Pending.
	Acked bool `json:"acked,omitempty"`
}

// ConfirmStore persists confirmations durably
type ConfirmStore struct {
	r redis.Cmdable
}

func NewConfirmStore(r redis.Cmdable) *ConfirmStore { return &ConfirmStore{r: r} }

// Get returns the stored confirmation for a booking, if any
func (s *ConfirmStore) Get(ctx context.Context, id openapi_types.UUID) (Confirmation, bool, error) {
	raw, err := s.r.HGet(ctx, confirmedKey, id.String()).Result()
	if errors.Is(err, redis.Nil) {
		return Confirmation{}, false, nil
	}
	if err != nil {
		return Confirmation{}, false, err
	}
	var c Confirmation
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		return Confirmation{}, false, err
	}
	return c, true, nil
}

// Begin durably claims a termination BEFORE KTMB is touched. The FIRST record for a
// booking wins (a redelivered job, or zinc's re-publish, resumes it), and the stored
// one is returned.
func (s *ConfirmStore) Begin(ctx context.Context, id openapi_types.UUID, bookingNo, ticketNo, runId string, at time.Time) (Confirmation, error) {
	c := Confirmation{RunId: runId, BookingNo: bookingNo, TicketNo: ticketNo, Phase: PhaseStarted, At: at.UTC()}
	raw, err := json.Marshal(c)
	if err != nil {
		return Confirmation{}, err
	}
	if _, err := s.r.HSetNX(ctx, confirmedKey, id.String(), raw).Result(); err != nil {
		return Confirmation{}, err
	}
	got, ok, err := s.Get(ctx, id)
	if err != nil {
		return Confirmation{}, err
	}
	if !ok {
		return Confirmation{}, fmt.Errorf("confirmation vanished after being recorded")
	}
	return got, nil
}

// ForcePut overwrites a record WITHOUT holding the lease. Only for tests and operator
// tooling: the terminator itself always writes through a Lease.
func (s *ConfirmStore) ForcePut(ctx context.Context, id openapi_types.UUID, c Confirmation) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return s.r.HSet(ctx, confirmedKey, id.String(), raw).Err()
}

func leaseKey(id openapi_types.UUID) string { return leasePrefix + id.String() }

// leasePrefix: one lease per booking; whoever holds it is the only worker allowed to
// talk to KTMB about that booking
const leasePrefix = "nitrite.tin:terminator:lease:"

// leaseTTL is how long a lease lives without being renewed; a worker renews it while it
// works, so only a dead or stuck worker's lease expires
var leaseTTL = 60 * time.Second

// Lease is one worker's exclusive claim on a booking's termination across ALL pods
// (SET NX PX with an owner token, renewed while working, released by compare-and-delete).
// Every record write is conditional on still holding it.
type Lease struct {
	s     *ConfirmStore
	id    openapi_types.UUID
	token string
}

var renewScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0`)

var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

// the record write happens only while the lease is still ours
var putIfLeasedScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('HSET', KEYS[2], ARGV[2], ARGV[3])
return 1`)

// Acquire takes the booking's lease, or reports false when another worker holds it
func (s *ConfirmStore) Acquire(ctx context.Context, id openapi_types.UUID) (*Lease, bool, error) {
	token := uuid.NewString()
	ok, err := s.r.SetNX(ctx, leaseKey(id), token, leaseTTL).Result()
	if err != nil || !ok {
		return nil, false, err
	}
	return &Lease{s: s, id: id, token: token}, true, nil
}

// Renew extends the lease; false means it is no longer ours
func (l *Lease) Renew(ctx context.Context) (bool, error) {
	n, err := renewScript.Run(ctx, l.s.r, []string{leaseKey(l.id)}, l.token, leaseTTL.Milliseconds()).Int()
	return n == 1, err
}

// Release gives the lease up (only if it is still ours)
func (l *Lease) Release(ctx context.Context) {
	_, _ = releaseScript.Run(ctx, l.s.r, []string{leaseKey(l.id)}, l.token).Result()
}

// ErrLeaseLost: a write was refused because the lease is no longer ours
var ErrLeaseLost = fmt.Errorf("the termination lease is no longer held")

// Put writes the record only while the lease is held
func (l *Lease) Put(ctx context.Context, c Confirmation) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	n, err := putIfLeasedScript.Run(ctx, l.s.r, []string{leaseKey(l.id), confirmedKey}, l.token, l.id.String(), string(raw)).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLeaseLost
	}
	return nil
}

// Ack marks a confirmation zinc acknowledged. It is kept, not deleted: deleting it
// would let a duplicate termination message re-run the KTMB cancel.
func (l *Lease) Ack(ctx context.Context, c Confirmation) error {
	c.Acked = true
	return l.Put(ctx, c)
}

// Reject marks a confirmation zinc refused permanently
func (l *Lease) Reject(ctx context.Context, c Confirmation) error {
	c.Rejected = true
	return l.Put(ctx, c)
}

// Pending lists the confirmed cancellations still to be reported to zinc
func (s *ConfirmStore) Pending(ctx context.Context) (map[string]Confirmation, error) {
	return s.list(ctx, func(c Confirmation) bool { return c.Phase == PhaseConfirmed })
}

// Unfinished lists the terminations claimed but not yet confirmed at KTMB: the work a
// restart (or a lost queue message) must resume
func (s *ConfirmStore) Unfinished(ctx context.Context) (map[string]Confirmation, error) {
	return s.list(ctx, func(c Confirmation) bool { return c.Phase == PhaseStarted || c.Phase == PhaseCancelling })
}

func (s *ConfirmStore) list(ctx context.Context, want func(Confirmation) bool) (map[string]Confirmation, error) {
	all, err := s.r.HGetAll(ctx, confirmedKey).Result()
	if err != nil {
		return nil, err
	}
	out := map[string]Confirmation{}
	for id, raw := range all {
		var c Confirmation
		if json.Unmarshal([]byte(raw), &c) != nil || c.Rejected || c.Acked || !want(c) {
			continue
		}
		out[id] = c
	}
	return out, nil
}

type confirmReporter interface {
	PostApiVVersionBookingIdKtmbCancellationConfirmed(ctx context.Context, version string, id openapi_types.UUID, body zinc.PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody, reqEditors ...zinc.RequestEditorFn) (*http.Response, error)
}

type reportOutcome int

const (
	reportAcked     reportOutcome = iota // 2xx
	reportRetry                          // 409 (not Terminated yet), 5xx, network: later
	reportPermanent                      // 400 / 404: retrying cannot help
)

// reportTimeout bounds one report to zinc
var reportTimeout = 15 * time.Second

func newRunID() string { return uuid.NewString() }

// report sends one confirmation and classifies the answer
func (t *Terminator) report(ctx context.Context, id openapi_types.UUID, c Confirmation) (reportOutcome, error) {
	if t.confirm == nil {
		return reportRetry, fmt.Errorf("cancellation reporter is not configured")
	}
	runId := c.RunId
	if !attemptIDPattern.MatchString(runId) {
		runId = newRunID() // never send an id zinc would reject
	}
	// bound the whole exchange (headers and body): a zinc that accepts the connection
	// and goes quiet must not stall the drain of every other pending report
	rctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()
	resp, err := t.confirm.PostApiVVersionBookingIdKtmbCancellationConfirmed(rctx, "1.0", id,
		zinc.PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody{AttemptId: runId})
	if err != nil {
		return reportRetry, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return reportAcked, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	switch {
	// 400: an invalid attempt id: retrying the same request cannot help
	case resp.StatusCode == http.StatusBadRequest:
		return reportPermanent, fmt.Errorf("zinc refused the cancellation report: status 400")
	// 404 with zinc's explicit booking_not_found problem: the booking does not exist. Any
	// OTHER 404 (a route not deployed yet during a mixed rollout) is retried.
	case resp.StatusCode == http.StatusNotFound && zinc.IsBookingNotFound(resp.StatusCode, body):
		return reportPermanent, fmt.Errorf("zinc refused the cancellation report: booking not found")
	// 409 (the booking is not Terminated yet), 503, other 5xx, a missing route: retry
	default:
		return reportRetry, fmt.Errorf("status %d: %s", resp.StatusCode, safelog.Body(body))
	}
}

// settle reports a stored confirmation once and updates the store: acked -> removed,
// permanent refusal -> kept as rejected (alert), anything else -> kept for the next try.
// It reports whether zinc acknowledged it.
func (t *Terminator) settle(ctx context.Context, ls *Lease, c Confirmation) bool {
	id := ls.id
	out, err := t.report(ctx, id, c)
	switch out {
	case reportAcked:
		if e := ls.Ack(ctx, c); e != nil {
			t.logger.Warn().Err(e).Str("bookingId", id.String()).Msg("zinc acknowledged the cancellation but the local record could not be marked; a later report is harmless (idempotent)")
		}
		t.logger.Info().Str("bookingId", id.String()).Msg("zinc acknowledged the KTMB cancellation")
		return true
	case reportPermanent:
		t.logger.Error().Err(err).Str("alert", "ktmb_cancellation_rejected").Str("bookingId", id.String()).
			Msg("ALERT: zinc permanently refused the KTMB cancellation report; the cancel is NOT re-run, the refund needs manual handling")
		if e := ls.Reject(ctx, c); e != nil {
			t.logger.Error().Err(e).Str("bookingId", id.String()).Msg("Failed to mark the cancellation report as rejected")
		}
		return false
	default:
		t.logger.Warn().Err(err).Str("bookingId", id.String()).Msg("Reporting the KTMB cancellation to zinc failed; it stays recorded and is retried (the cancel is never re-run)")
		return false
	}
}

// DrainConfirmations is the durable sweep. It (1) retries every confirmed cancellation
// zinc has not acknowledged and (2) resumes every termination that was claimed but not
// confirmed (a crash, a lost KTMB reply, a lost queue message), reconciling against the
// authoritative KTMB state instead of cancelling blindly.
func (t *Terminator) DrainConfirmations(ctx context.Context) {
	if t.store == nil {
		return
	}
	pending, err := t.store.Pending(ctx)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to list recorded KTMB cancellations")
		return
	}
	for raw, c := range pending {
		if ctx.Err() != nil {
			return
		}
		if id, err := uuid.Parse(raw); err == nil {
			t.advance(ctx, openapi_types.UUID(id), c)
		}
	}
	open, err := t.store.Unfinished(ctx)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to list unfinished terminations")
		return
	}
	for raw, c := range open {
		if ctx.Err() != nil {
			return
		}
		if !resumeDue(c, time.Now()) {
			continue
		}
		if id, err := uuid.Parse(raw); err == nil {
			t.advance(ctx, openapi_types.UUID(id), c)
		}
	}
}

// resumeDue backs a failing termination off (30 s doubling to 30 min) so an
// unresolvable one does not hammer KTMB or flood the alerts
func resumeDue(c Confirmation, now time.Time) bool {
	if c.LastTry.IsZero() {
		return true
	}
	wait := 30 * time.Second
	for i := 0; i < c.Attempts && wait < 30*time.Minute; i++ {
		wait *= 2
	}
	if wait > 30*time.Minute {
		wait = 30 * time.Minute
	}
	return now.Sub(c.LastTry) >= wait
}
