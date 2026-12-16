package terminator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// Confirmation is a KTMB-confirmed cancellation awaiting zinc's acknowledgement
type Confirmation struct {
	RunId string    `json:"runId"`
	At    time.Time `json:"at"`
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

// Record stores the confirmation; the FIRST one for a booking wins (the run id is
// audit only), and the stored one is returned.
func (s *ConfirmStore) Record(ctx context.Context, id openapi_types.UUID, runId string, at time.Time) (Confirmation, error) {
	c := Confirmation{RunId: runId, At: at.UTC()}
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

// Ack marks a confirmation zinc acknowledged. It is kept, not deleted: deleting it
// would let a duplicate termination message re-run the KTMB cancel.
func (s *ConfirmStore) Ack(ctx context.Context, id openapi_types.UUID, c Confirmation) error {
	c.Acked = true
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return s.r.HSet(ctx, confirmedKey, id.String(), raw).Err()
}

// Reject marks a confirmation zinc refused permanently
func (s *ConfirmStore) Reject(ctx context.Context, id openapi_types.UUID, c Confirmation) error {
	c.Rejected = true
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return s.r.HSet(ctx, confirmedKey, id.String(), raw).Err()
}

// Pending lists the confirmations still to be reported (acknowledged and rejected ones excluded)
func (s *ConfirmStore) Pending(ctx context.Context) (map[string]Confirmation, error) {
	all, err := s.r.HGetAll(ctx, confirmedKey).Result()
	if err != nil {
		return nil, err
	}
	out := map[string]Confirmation{}
	for id, raw := range all {
		var c Confirmation
		if json.Unmarshal([]byte(raw), &c) != nil || c.Rejected || c.Acked {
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
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return reportAcked, nil
	case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotFound:
		return reportPermanent, fmt.Errorf("zinc refused the cancellation report: status %d", resp.StatusCode)
	default:
		var body [512]byte
		n, _ := resp.Body.Read(body[:])
		return reportRetry, fmt.Errorf("status %d: %s", resp.StatusCode, safelog.Body(body[:n]))
	}
}

// settle reports a stored confirmation once and updates the store: acked -> removed,
// permanent refusal -> kept as rejected (alert), anything else -> kept for the next try.
// It reports whether zinc acknowledged it.
func (t *Terminator) settle(ctx context.Context, id openapi_types.UUID, c Confirmation) bool {
	out, err := t.report(ctx, id, c)
	switch out {
	case reportAcked:
		if e := t.store.Ack(ctx, id, c); e != nil {
			t.logger.Warn().Err(e).Str("bookingId", id.String()).Msg("zinc acknowledged the cancellation but the local record could not be marked; a later report is harmless (idempotent)")
		}
		t.logger.Info().Str("bookingId", id.String()).Msg("zinc acknowledged the KTMB cancellation")
		return true
	case reportPermanent:
		t.logger.Error().Err(err).Str("alert", "ktmb_cancellation_rejected").Str("bookingId", id.String()).
			Msg("ALERT: zinc permanently refused the KTMB cancellation report; the cancel is NOT re-run, the refund needs manual handling")
		if e := t.store.Reject(ctx, id, c); e != nil {
			t.logger.Error().Err(e).Str("bookingId", id.String()).Msg("Failed to mark the cancellation report as rejected")
		}
		return false
	default:
		t.logger.Warn().Err(err).Str("bookingId", id.String()).Msg("Reporting the KTMB cancellation to zinc failed; it stays recorded and is retried (the cancel is never re-run)")
		return false
	}
}

// DrainConfirmations retries every recorded, unacknowledged cancellation report. It
// never touches KTMB.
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
		id, err := uuid.Parse(raw)
		if err != nil {
			continue
		}
		t.settle(ctx, openapi_types.UUID(id), c)
	}
}
