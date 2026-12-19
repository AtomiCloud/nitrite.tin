package buyer

// Multi-slot / party ("feature") booking support in the buyer:
// docs/plans/multi-slot-booking.md in nitrite.zinc (§4.3, §4.4, §5). Everything in
// this file is reached only for a feature row bought in slot-aware mode; an
// ordinary row never touches it, so its calls stay byte-identical to before.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/featureq"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/trace"
)

// recoverExtra carries the feature-row fields of a recover record
type recoverExtra struct {
	Feature         bool
	PayToken        string
	EvidencePending bool
}

// apply copies the extra fields onto the record (no-op for an ordinary row)
func (e recoverExtra) apply(dto *lib.RecoverDto) {
	if !e.Feature {
		return
	}
	dto.Feature = true
	dto.PayToken = e.PayToken
	dto.EvidencePending = e.EvidencePending
	if e.EvidencePending {
		// these numbers are the buyer's own post-Complete ones: the only kind that may become verified
		dto.EvidenceKind = zinc.EvidenceVerified
	}
}

func extraOf(ex []recoverExtra) recoverExtra {
	if len(ex) == 0 {
		return recoverExtra{}
	}
	return ex[0]
}

// featureState is what one buy() invocation knows about a feature row
type featureState struct {
	// payToken is this invocation's pay-grant token (one per Pay invocation)
	payToken string
	// evidenceOK is true once zinc committed the verified evidence of this attempt
	evidenceOK bool
	// evidenceQueued is true once a durable recover item holds the numbers, train and token
	evidenceQueued bool
}

func (c *Client) featureQueue() *featureq.Queue {
	if c.featureQ != nil {
		return c.featureQ
	}
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return nil
	}
	return featureq.New(c.stateRedis.Client, c.recovererCfg.FeatureQueueName)
}

// routeRecover durably queues an encrypted recover record: a feature item goes to the
// leased feature queue (routing fields in clear next to the payload), anything else to
// the plain recover queue exactly as before. Retried like the plain push.
func (c *Client) routeRecover(ctx context.Context, tracer trace.Tracer, enc string, dto lib.RecoverDto) error {
	if !dto.Feature {
		return c.pushRecover(ctx, tracer, enc)
	}
	q := c.featureQueue()
	if q == nil {
		return errors.New("no durable store for the feature recover queue")
	}
	return retryBackoff(c.buyerCfg.ParkRetries, func(attempt int) error {
		err := q.Enqueue(ctx, dto.BookingId, dto.AttemptId, enc)
		if err != nil {
			c.logger.Error().Ctx(ctx).Err(err).Int("attempt", attempt).Msg("Failed to enqueue the feature recover item")
		}
		return err
	})
}

// savePayToken persists the pay-grant token with the attempt record BEFORE the grant
// is asked for, so a recoverer that later finds the ticket linked to this attempt
// knows the buyer held the grant. No durable store = nothing to persist.
func (c *Client) savePayToken(ctx context.Context, bookingId, attemptID, payToken string) error {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return nil
	}
	sctx, cancel := detached(ctx, parkTimeout)
	defer cancel()
	return attempt.MarkPayToken(sctx, c.stateRedis.Client, bookingId, attemptID, payToken)
}

// grantPayFence asks zinc for the pay fence: ONE call, never retried. Only a 2xx lets
// the buyer Pay; any other answer, an error or a lost answer means "do not Pay".
func (c *Client) grantPayFence(ctx context.Context, id openapi_types.UUID, attemptID, payToken string) error {
	gctx, cancel := context.WithTimeout(ctx, c.zincCallTimeout())
	defer cancel()
	resp, err := c.zinc.PostApiVVersionBookingMachinePayingId(gctx, "1.0", id, zinc.WithAttemptId(attemptID), zinc.WithPayToken(payToken))
	if err != nil {
		return fmt.Errorf("pay fence not granted (no answer): %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		c.logger.Warn().Ctx(ctx).Int("status", resp.StatusCode).Str("code", zinc.ProblemCode(body)).Str("bookingId", id.String()).Msg("zinc refused the pay fence, not paying")
		return fmt.Errorf("pay fence refused: status %d", resp.StatusCode)
	}
	// a 2xx must be a real grant (payStartedAt, echoes matching), not any generic 200
	if verr := zinc.ValidateGrant(body, attemptID, payToken); verr != nil {
		c.logger.Error().Ctx(ctx).Err(verr).Str("bookingId", id.String()).Msg("zinc answered 2xx but it is not a pay fence grant, not paying")
		return fmt.Errorf("pay fence answer invalid: %w", verr)
	}
	return nil
}

// payNotSent tells zinc this Pay invocation was never sent: it clears the fence (if the
// grant landed) and moves the row to Pending with the usual revert settlement. It is
// token-bound, so a delayed call can never re-open a row that moved on. 200 and 409
// (stale: it moved on already) are final; a lost answer is retried a few times.
func (c *Client) payNotSent(ctx context.Context, id openapi_types.UUID, attemptID, payToken string) {
	rctx, cancel := detached(ctx, revertAttemptTimeout)
	defer cancel()
	err := retryBackoffCtx(rctx, 3, func(int) error {
		actx, acancel := context.WithTimeout(rctx, c.zincCallTimeout())
		defer acancel()
		resp, e := c.zinc.PostApiVVersionBookingMachinePayNotSentId(actx, "1.0", id, zinc.WithAttemptId(attemptID), zinc.WithPayToken(payToken))
		if e != nil {
			return e
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusOK:
			return nil
		case resp.StatusCode == http.StatusConflict:
			// stale: the row is not on this attempt/token any more (ended, completed, another attempt)
			c.logger.Warn().Ctx(ctx).Str("bookingId", id.String()).Str("code", zinc.ProblemCode(body)).Msg("pay-not-sent refused as stale: nothing to undo")
			return nil
		}
		return fmt.Errorf("pay-not-sent: status %d: %s", resp.StatusCode, safelog.Body(body))
	})
	if err != nil {
		// the row stays Buying: unfenced, the helium reverter recycles it after 5 minutes;
		// fenced, the recoverer parks it for a human. Never a second Pay.
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", id.String()).Msg("Failed to report pay-not-sent (helium recycles an unfenced row after 5 min, a fenced one goes to the recoverer)")
		return
	}
	c.logger.Info().Ctx(ctx).Str("bookingId", id.String()).Msg("Feature booking reported pay-not-sent, back to Pending")
}

// abortFeature ends a feature attempt that never reached KTMB Pay: the seat is released
// and zinc is told with the same token. It never errors.
func (c *Client) abortFeature(ctx context.Context, why string, id openapi_types.UUID, attemptID string, fx *featureState, latest, original ktmbTokens) {
	c.markNoPay(ctx, id.String(), attemptID)
	c.cleanupSeat(ctx, why, latest, original)
	c.payNotSent(ctx, id, attemptID, fx.payToken)
}

// writeVerifiedEvidence writes the grant holder's `verified` evidence (attemptId +
// payToken) for the ticket KTMB just issued. A non-2xx or lost answer is an error.
func (c *Client) writeVerifiedEvidence(ctx context.Context, id openapi_types.UUID, attemptID, payToken, bookingNo, ticketNo, train string) error {
	ectx, cancel := context.WithTimeout(ctx, c.zincCallTimeout())
	defer cancel()
	resp, err := c.zinc.PostApiVVersionBookingMachineAttemptEvidenceId(ectx, "1.0", id, zinc.AttemptEvidenceReq{
		Kind: zinc.EvidenceVerified, KtmbBookingNo: bookingNo, KtmbTicketNo: ticketNo, Time: train, Source: "buyer-complete",
	}, zinc.WithAttemptId(attemptID), zinc.WithPayToken(payToken))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("attempt-evidence: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	// the RETURNED kind counts: zinc may record an observation for a contested ownership. That is not
	// committed verified evidence, so the numbers still go to the durable recover item.
	var res zinc.AttemptEvidenceRes
	if jerr := json.Unmarshal(body, &res); jerr != nil || res.Kind != zinc.EvidenceVerified {
		// only an explicit `verified` is committed proof; observed, missing or malformed keeps the
		// numbers in the durable recover item
		return fmt.Errorf("attempt-evidence: zinc recorded %q, not verified", res.Kind)
	}
	return nil
}

// recordEvidenceNow is the AfterComplete hook: right after KTMB Complete returned the
// booking and ticket numbers (before printing) the verified evidence is written, with
// one retry, so a crash during printing or reporting can never lose the ticket. It returns nil only
// once something durable holds the numbers: zinc's commit or the fallback recover item.
func (c *Client) recordEvidenceNow(ctx context.Context, id openapi_types.UUID, attemptID string, fx *featureState, bookingNo, ticketNo, train string, durable func(ctx context.Context) error) error {
	ectx, cancel := detached(ctx, parkTimeout)
	defer cancel()
	err := retryBackoffCtx(ectx, 2, func(int) error {
		return c.writeVerifiedEvidence(ectx, id, attemptID, fx.payToken, bookingNo, ticketNo, train)
	})
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", id.String()).Str("bookingNo", bookingNo).Msg("Could not write the verified evidence yet (the numbers go into the recover item)")
		// before anything else happens to these numbers (the sleep, the print): a durable, encrypted
		// recover item that any worker can use to retry the write
		// (its OWN detached budget: the evidence retries above may have used the whole one)
		if durable == nil {
			return fmt.Errorf("evidence not committed and no durable fallback: %w", err)
		}
		dctx, dcancel := detached(ctx, parkTimeout)
		defer dcancel()
		if derr := durable(dctx); derr != nil {
			c.logger.Error().Ctx(ctx).Err(derr).Str("alert", "feature_numbers_not_durable").Str("bookingId", id.String()).Str("bookingNo", bookingNo).Msg("ALERT: a paid ticket's numbers have NO durable record (zinc evidence, feature queue and pay intent all failed): not printing, parking")
			return fmt.Errorf("no durable record of the ticket numbers: %w", derr)
		}
		fx.evidenceQueued = true
		return nil
	}
	fx.evidenceOK = true
	c.logger.Info().Ctx(ctx).Str("bookingId", id.String()).Str("bookingNo", bookingNo).Msg("Verified evidence recorded in zinc")
	return nil
}

// errCompleteStale: zinc answered a feature row's complete with 409 stale. It is NOT
// success (the attempt is not the booking's live one, or the row moved on)
var errCompleteStale = errors.New("complete refused as stale for a feature booking")

// completeExtra is the feature-row part of a complete
type completeExtra struct {
	Feature  bool
	PayToken string
	Train    string
}

// finishFeature reports the ticket of a feature row to zinc and settles the pay intent.
// A complete answered 409 stale is not success: the verified evidence must be committed
// (it normally is already) and the intent is kept until it is; failing that, the numbers,
// train and grant token go into the encrypted recover item so any worker retries the write.
func (c *Client) finishFeature(ctx context.Context, id openapi_types.UUID, direction, date, t string, p Passenger,
	purchase PurchaseResult, userData, bookingData, attemptID string, fx *featureState, intent *payIntent) error {
	c.markBooked(ctx, id.String(), attemptID, purchase.BookingNo)
	err := c.completeWithZinc(ctx, id, purchase.BookingNo, purchase.TicketNo, purchase.KtmbAmount, purchase.KtmbCurrency, purchase.PDF, attemptID,
		completeExtra{Feature: true, PayToken: fx.payToken, Train: t})
	if err == nil {
		c.finishPayIntent(ctx, intent, id)
		return nil
	}
	if errors.Is(err, errCompleteStale) {
		c.logger.Error().Ctx(ctx).Str("alert", "feature_complete_stale").Str("bookingId", id.String()).Str("attemptId", attemptID).Str("bookingNo", purchase.BookingNo).
			Msg("ALERT: zinc refused the complete of a paid feature booking as stale; not success, recording verified evidence")
		if !fx.evidenceOK {
			ectx, cancel := detached(ctx, parkTimeout)
			e := retryBackoffCtx(ectx, c.buyerCfg.ParkRetries, func(int) error {
				return c.writeVerifiedEvidence(ectx, id, attemptID, fx.payToken, purchase.BookingNo, purchase.TicketNo, t)
			})
			cancel()
			fx.evidenceOK = e == nil
		}
		if fx.evidenceOK {
			c.finishPayIntent(ctx, intent, id)
			return nil
		}
	} else {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingNo", purchase.BookingNo).Str("ticketNo", purchase.TicketNo).Msg("Failed to report completed ticket to zinc, parking booking for recovery")
	}
	pctx, pcancel := detached(ctx, parkTimeout)
	defer pcancel()
	perr := c.park(pctx, id, direction, date, t, p, purchase.BookingNo, purchase.TicketNo, userData, bookingData, false, attemptID, false,
		recoverExtra{Feature: true, PayToken: fx.payToken, EvidencePending: !fx.evidenceOK})
	if perr == nil && fx.evidenceOK {
		// the pay intent is kept until zinc committed the evidence or the completion; while the
		// evidence is pending the queued item carries the numbers and the intent defers to it
		c.finishPayIntent(pctx, intent, id)
	}
	return perr
}

// queueEvidencePending durably queues (feature queue) the encrypted numbers, train and grant token of
// a paid ticket whose verified evidence zinc has not committed, without any zinc transition
func (c *Client) queueEvidencePending(ctx context.Context, id openapi_types.UUID, direction, date, t string, p Passenger,
	bookingNo, ticketNo, attemptID string, fx *featureState) error {
	dto := c.recoverRecord(id, direction, date, t, p, bookingNo, ticketNo, attemptID, true, c.now(),
		recoverExtra{Feature: true, PayToken: fx.payToken, EvidencePending: true})
	enc, err := c.recoverEncr.EncryptAny(dto)
	if err != nil {
		return err
	}
	return c.routeRecover(ctx, nil, enc, dto)
}

// keepNumbersInIntent is the last durable place for a paid ticket's numbers: a pay-intent outbox record
// carrying BOTH booking and ticket numbers, the train, the verified kind and the grant token. It first
// swaps the buyer's own numberless intent for it; when that intent is already gone (another buyer's drain
// promoted and deleted it) it UPSERTS the proof-bearing record as a fresh, immediately due outbox entry.
// Its own detached write deadline: the evidence retries before it may have used the shared one. A drain
// promotes it and recovery consumes it. The returned intent is the one to finish later.
func (c *Client) keepNumbersInIntent(ctx context.Context, in *payIntent, id openapi_types.UUID, direction, date, t string, p Passenger,
	bookingNo, ticketNo, attemptID string, fx *featureState) (*payIntent, error) {
	if !c.payIntentsEnabled() {
		return in, errors.New("no durable store to hold the ticket numbers")
	}
	at := c.now()
	if in != nil {
		at = in.at
	}
	dto := c.recoverRecord(id, direction, date, t, p, bookingNo, ticketNo, attemptID, true, at,
		recoverExtra{Feature: true, PayToken: fx.payToken, EvidencePending: true})
	enc, err := c.recoverEncr.EncryptAny(dto)
	if err != nil {
		return in, err
	}
	wctx, cancel := detached(ctx, cleanupWriteTimeout*2)
	defer cancel()
	if in != nil {
		ok, err := payintent.Replace(wctx, c.stateRedis.Client, c.payIntentQueue(), in.member, enc)
		if err != nil {
			return in, err
		}
		if ok {
			in.member = enc
			return in, nil
		}
		c.logger.Warn().Ctx(ctx).Str("bookingId", id.String()).Msg("The pay intent is gone (another buyer promoted it): upserting a proof-bearing record")
	}
	// due now: a drain (this or another buyer's) promotes it to the strong queue as soon as it can
	if err := c.stateRedis.Client.ZAdd(wctx, c.payIntentQueue(), redis.Z{Score: float64(c.now().Unix()), Member: enc}).Err(); err != nil {
		return in, err
	}
	return &payIntent{member: enc, attemptID: attemptID, at: at}, nil
}
