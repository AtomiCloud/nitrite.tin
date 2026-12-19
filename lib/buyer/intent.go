package buyer

import (
	"context"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"go.opentelemetry.io/otel"
)

const (
	// payIntentLease is how long a pay intent may stay unfinished before a drain
	// promotes it to the recover queue: longer than Pay + Complete + Print + the
	// zinc complete retries, shorter than the uncertain-outcome grace
	payIntentLease = 5 * time.Minute
	// payIntentClaimLease hides an intent from other workers while one promotes it
	payIntentClaimLease = 60 * time.Second
	payIntentBatch      = 20
)

// payIntent is the durable "KTMB Pay is about to run" record of one booking
type payIntent struct {
	member    string
	attemptID string
	at        time.Time
}

func (c *Client) payIntentsEnabled() bool {
	return c.pendingEnabled() && c.recoverEncr != nil
}

func (c *Client) payIntentQueue() string { return payintent.DefaultQueue }

// recoverRecord is the recovery record of a booking: what park queues, and what
// a pay intent promotes when the buyer never got to park
func (c *Client) recoverRecord(id openapi_types.UUID, direction, date, t string, p Passenger,
	bookingNo, ticketNo, attemptID string, uncertain bool, uncertainAt time.Time, ex ...recoverExtra) lib.RecoverDto {
	dto := lib.RecoverDto{
		BookingId:      id.String(),
		Direction:      direction,
		Date:           date,
		Time:           t,
		FullName:       p.FullName,
		Gender:         p.Gender,
		PassportExpiry: p.PassportExpiry,
		PassportNumber: p.PassportNumber,
		BookingNo:      bookingNo,
		TicketNo:       ticketNo,
		Attempts:       0,
		AttemptId:      attemptID,
		Uncertain:      uncertain,
	}
	if uncertain {
		dto.UncertainAt = uncertainAt.UTC().Format(time.RFC3339)
	}
	extraOf(ex).apply(&dto)
	return dto
}

// beginPayIntent is the pre-Pay hook. In order: write the pay intent (an
// uncertain recover record, due after the lease, plus the "Pay began at" marker),
// then drop the seat guard so a drain can never cancel a seat that is being paid
// for. Either failing aborts the Pay (the caller releases the seat); a failed
// guard drop also withdraws the intent. With no durable store it is a no-op.
func (c *Client) beginPayIntent(ctx context.Context, id openapi_types.UUID, direction, date, t string, p Passenger, attemptID string, ex ...recoverExtra) (*payIntent, error) {
	if !c.payIntentsEnabled() {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	at := c.now()
	enc, err := c.recoverEncr.EncryptAny(c.recoverRecord(id, direction, date, t, p, "", "", attemptID, true, at, ex...))
	if err != nil {
		return nil, err
	}
	wctx, cancel := detached(ctx, cleanupWriteTimeout*2)
	defer cancel()
	if err := payintent.Begin(wctx, c.stateRedis.Client, c.payIntentQueue(), enc, id.String(), attemptID, at, payIntentLease); err != nil {
		return nil, err
	}
	in := &payIntent{member: enc, attemptID: attemptID, at: at}
	if err := c.dropGuard(ctx, true); err != nil {
		_ = payintent.Clean(wctx, c.stateRedis.Client, c.payIntentQueue(), enc, id.String(), attemptID, at)
		return nil, err
	}
	return in, nil
}

// cleanPayIntent withdraws the intent of a Pay that provably moved no money
func (c *Client) cleanPayIntent(ctx context.Context, in *payIntent, id openapi_types.UUID) {
	if in == nil {
		return
	}
	dctx, cancel := detached(ctx, cleanupWriteTimeout*2)
	defer cancel()
	if err := payintent.Clean(dctx, c.stateRedis.Client, c.payIntentQueue(), in.member, id.String(), in.attemptID, in.at); err != nil {
		c.logger.Warn().Err(err).Str("bookingId", id.String()).Msg("Failed to withdraw the pay intent (a drain promotes it to an uncertain recover record)")
	}
}

// finishPayIntent removes the outbox entry once the outcome is durably handled
// elsewhere (completed in zinc, or the recover record queued)
func (c *Client) finishPayIntent(ctx context.Context, in *payIntent, id openapi_types.UUID) {
	if in == nil {
		return
	}
	dctx, cancel := detached(ctx, cleanupWriteTimeout*2)
	defer cancel()
	if err := payintent.Done(dctx, c.stateRedis.Client, c.payIntentQueue(), in.member); err != nil {
		c.logger.Warn().Err(err).Str("bookingId", id.String()).Msg("Failed to clear the pay intent (a drain promotes a duplicate recover record, which the recoverer ignores)")
	}
}

// drainPayIntents promotes every pay intent whose lease has passed to the
// recover queue: its buyer was cut off (hard drain closed Redis, or the process
// died) between Pay and parking. The record is flagged uncertain since the moment
// Pay began, so the recoverer reconciles against KTMB's ticket list and never
// recycles the booking inside the grace.
func (c *Client) drainPayIntents(ctx context.Context) {
	if !c.payIntentsEnabled() {
		return
	}
	rdb := c.stateRedis.Client
	now := c.now()
	due, err := payintent.Due(ctx, rdb, c.payIntentQueue(), now, payIntentBatch)
	if err != nil {
		c.logger.Error().Err(err).Msg("Pay intent drain failed")
		return
	}
	tracer := otel.Tracer(c.psm)
	for _, member := range due {
		ok, e := payintent.Claim(ctx, rdb, c.payIntentQueue(), member, now, payIntentClaimLease)
		if e != nil || !ok {
			continue
		}
		dto, e := c.recoverEncr.DecryptAny(member)
		if e != nil {
			c.logger.Error().Err(e).Msg("Dropping an unreadable pay intent")
			_ = payintent.Done(ctx, rdb, c.payIntentQueue(), member)
			continue
		}
		if dto.Feature {
			// check-and-enqueue is one atomic step: an item already queued or claimed for this
			// booking+attempt wins and the intent defers (it is retried after its lease)
			q := c.featureQueue()
			if q == nil {
				continue
			}
			added, e := q.EnqueueIfAbsent(ctx, dto.BookingId, dto.AttemptId, member)
			if e != nil {
				c.logger.Error().Err(e).Str("bookingId", dto.BookingId).Msg("Could not promote the pay intent, it is retried after its lease")
				continue
			}
			if !added {
				c.logger.Info().Str("bookingId", dto.BookingId).Msg("Pay intent deferred to the queued feature recover item")
				continue
			}
		} else if e = c.routeRecover(ctx, tracer, member, dto); e != nil {
			c.logger.Error().Err(e).Str("bookingId", dto.BookingId).Msg("Could not promote the pay intent, it is retried after its lease")
			continue
		}
		_ = payintent.Done(ctx, rdb, c.payIntentQueue(), member)
		c.logger.Warn().Str("bookingId", dto.BookingId).Msg("Pay intent of a buyer that never finished promoted to an uncertain recover record")
		c.recordCounter(ctx, "buyer_pay_intent_total", "promoted")
	}
}
