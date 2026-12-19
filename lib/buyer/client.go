package buyer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/featureq"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/reserver"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/AtomiCloud/nitrite.tin/lib/walletlow"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/telemetry"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"strconv"
	"time"
)

type Client struct {
	buyer            *Buyer
	stateRedis       *otelredis.OtelRedis
	streamRedis      *otelredis.OtelRedis
	otelConfigurator *telemetry.OtelConfigurator
	logger           *zerolog.Logger
	streamsCfg       config.StreamConfig
	buyerCfg         config.BuyerConfig
	recovererCfg     config.RecovererConfig
	psm              string
	zinc             *zinc.Client
	encr             encryptor.Encryptor[reserver.ReserveDto]
	recoverEncr      encryptor.Encryptor[lib.RecoverDto]
	// releaseFn overrides releasing a KTMB reservation (tests only); nil = KTMB
	releaseFn func(ctx context.Context, userData, bookingData string) error
	// nowFn overrides the clock (tests only); nil = time.Now
	nowFn func() time.Time
	// pendEncr encrypts durable pending seat-release records (nil = none kept)
	pendEncr encryptor.Encryptor[PendingRelease]
	// track registers in-flight hold work with the shutdown sequence (nil = none)
	track func() func()
	// durableHook runs before a durable write starts (tests only: simulates slow Redis)
	durableHook func()
	// slot is the multi-slot mode switch (slotmode.go)
	slot slotMode
	// featureQ overrides the feature recover queue (tests only); nil = built from stateRedis
	featureQ *featureq.Queue
}

var baseDelay = 1 * time.Second

// retryBackoff runs op up to retries times (min 1) with exponential backoff
// between attempts, returning nil on the first success or the last error.
func retryBackoff(retries int, op func(attempt int) error) error {
	if retries < 1 {
		retries = 1
	}
	var lastErr error
	for attempt := 0; attempt < retries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(math.Pow(2, float64(attempt-1))) * baseDelay)
		}
		if lastErr = op(attempt); lastErr == nil {
			return nil
		}
	}
	return lastErr
}

// retryBackoffCtx is retryBackoff that stops sleeping and retrying once ctx ends
// (the drain budget is spent): the caller then parks the booking at once instead
// of sleeping past the process exit
func retryBackoffCtx(ctx context.Context, retries int, op func(attempt int) error) error {
	if retries < 1 {
		retries = 1
	}
	var lastErr error
	for attempt := 0; attempt < retries; attempt++ {
		if attempt > 0 {
			t := time.NewTimer(time.Duration(math.Pow(2, float64(attempt-1))) * baseDelay)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return errors.Join(lastErr, ctx.Err())
			}
		}
		if lastErr = op(attempt); lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return lastErr
		}
	}
	return lastErr
}

func CreateForm(values map[string]io.Reader, fields ...map[string]string) (s string, reader io.Reader, err error) {
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	for key, r := range values {
		var fw io.Writer
		if fw, err = w.CreateFormFile(key, key); err != nil {
			return
		}
		if _, err = io.Copy(fw, r); err != nil {
			return
		}

	}
	for _, formFields := range fields {
		for key, value := range formFields {
			if err = w.WriteField(key, value); err != nil {
				return
			}
		}
	}
	if err = w.Close(); err != nil {
		return
	}

	return w.FormDataContentType(), &b, nil
}

func New(buyer *Buyer, stateRedis, streamRedis *otelredis.OtelRedis, otelConfigurator *telemetry.OtelConfigurator, logger *zerolog.Logger,
	streamsCfg config.StreamConfig, buyerCfg config.BuyerConfig, recovererCfg config.RecovererConfig, psm string, zinc *zinc.Client,
	enrc encryptor.Encryptor[reserver.ReserveDto], recoverEncr encryptor.Encryptor[lib.RecoverDto]) *Client {
	return &Client{
		buyer:            buyer,
		stateRedis:       stateRedis,
		streamRedis:      streamRedis,
		otelConfigurator: otelConfigurator,
		logger:           logger,
		streamsCfg:       streamsCfg,
		buyerCfg:         buyerCfg,
		recovererCfg:     recovererCfg,
		psm:              psm,
		zinc:             zinc,
		encr:             enrc,
		recoverEncr:      recoverEncr,
	}
}

func (c *Client) Start(ctx context.Context) error {
	maxCounter := c.buyerCfg.BackoffLimit

	// multi-slot mode switch: capabilities at start and every 5 min (no-op unless buyer.slotAware)
	go c.watchCapabilities(ctx)

	// retry durable pending seat releases in the background until shutdown
	go func() {
		tick := time.NewTicker(pendingDrainInterval)
		defer tick.Stop()
		for {
			c.drainPendingReleases(ctx)
			c.drainPayIntents(ctx)
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()

	errorCounter := 0

	for {
		shouldExit, err := c.loop(ctx)
		if err != nil {
			if errorCounter >= maxCounter {
				c.logger.Error().Err(err).Msg("Failed all backoff attempts, exiting...")
				return err
			}
			secRetry := math.Pow(2, float64(errorCounter))
			c.logger.Info().Msgf("Retrying operation in %f seconds", secRetry)
			delay := time.Duration(secRetry) * baseDelay
			time.Sleep(delay)
			errorCounter++
		} else {
			errorCounter = 0
		}
		if shouldExit {
			break
		}
	}
	return nil
}

func (c *Client) loop(ctx context.Context) (bool, error) {
	shutdown, err := c.otelConfigurator.Configure(ctx)
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to configure telemetry")
		return true, err
	}
	defer func() {
		deferErr := telemetry.Flush(ctx, shutdown)
		if deferErr != nil {
			panic(deferErr)
		}
	}()

	tracer := otel.Tracer(c.psm)

	c.logger.Info().Ctx(ctx).Str("queue", c.streamsCfg.Reserver).Msg("Buyer waiting for reserver message...")
	err = c.streamRedis.QueuePop(ctx, tracer, c.streamsCfg.Reserver, func(ctx context.Context, message json.RawMessage) error {
		c.logger.Info().Ctx(ctx).Msg("Buyer received reserver emitted signal")
		var output string
		e := json.Unmarshal(message, &output)
		if e != nil {
			c.logger.Error().Err(e).Msg("Failed to unmarshal reserver emitted signal")
			return e
		}
		reserveDto, e := c.encr.DecryptAny(output)
		if e != nil {
			c.logger.Error().Err(e).Msg("Failed to decrypt reserver emitted signal")
			return e
		}
		c.logReserve(ctx, reserveDto)
		return c.handleHold(ctx, reserveDto)
	})
	if err != nil {
		c.logger.Error().
			Err(err).
			Msg("Failed to read from redis list in buyer (from reserver)")
		return false, err
	} else {
		c.logger.Info().Msg("Buyer queue pop loop ended without failure")
	}
	return false, nil
}

// logReserve records that a hold arrived. It never logs the DTO itself: that
// carries the KTMB session and hold tokens, which are credentials.
func (c *Client) logReserve(ctx context.Context, r reserver.ReserveDto) {
	c.logger.Info().Ctx(ctx).Str("holdId", holdID(r.BookingData)).Str("date", r.Date).Str("time", r.Time).Str("dir", r.Direction).Msg("Reserver emitted signal decrypted")
}

// handleHold claims the hold by its stable id (so a duplicated queue message
// can never reach KTMB Buy twice, even across workers) and buys for it
func (c *Client) handleHold(ctx context.Context, reserveDto reserver.ReserveDto) error {
	if c.track != nil {
		defer c.track()()
	}
	hid := holdID(reserveDto.BookingData)
	claimed, cerr := c.claimHold(ctx, hid)
	if cerr != nil {
		// ownership is unknown: another worker may own (and be paying with) this
		// seat, so neither buy NOR cancel it. It expires on its own at KTMB.
		c.logger.Error().Err(cerr).Str("holdId", hid).Msg("Failed to claim the hold: not buying and NOT cancelling the seat until ownership is reconciled")
		c.recordCounter(ctx, "buyer_hold_claim_error_total", "left")
		return cerr
	}
	if !claimed {
		// a duplicated queue message: the first delivery owns the seat, so do not touch it
		c.logger.Warn().Str("holdId", hid).Msg("Duplicate hold delivery ignored")
		c.recordCounter(ctx, "buyer_duplicate_hold_total", "ignored")
		return nil
	}
	defer c.finishHold(ctx, hid)
	// write-ahead: the seat is durably recorded before any zinc or KTMB call, so a
	// hard drain that closes Redis while a zinc call is stuck cannot lose it
	ctx, stopGuard := c.guardSeat(ctx, ktmbTokens{reserveDto.UserData, reserveDto.BookingData})
	defer stopGuard()
	er := c.buy(ctx, reserveDto.Direction, reserveDto.Date, reserveDto.Time, reserveDto.UserData, reserveDto.BookingData, reserveDto.ReservedAt)
	if er != nil {
		c.logger.Error().Err(er).Str("date", reserveDto.Date).Str("time", reserveDto.Time).Str("dir", reserveDto.Direction).Msg("Failed to buy")
		return er
	}
	return nil
}

func (c *Client) buy(ctx context.Context, direction, date, t, userData, bookingData, reservedAt string) error {
	popTime := c.now()
	c.logSeatAge(ctx, reservedAt, popTime, direction, date, t)

	data, ok, err := c.offerSeat(ctx, popTime, reservedAt, direction, date, t, userData, bookingData)
	if err != nil || !ok {
		return err
	}

	attemptID := ""
	if data.PaymentAttemptId != nil {
		attemptID = data.PaymentAttemptId.String()
	}

	// feature row (multi-slot / party booking, slot-aware mode): the pay fence rules apply.
	// Ordinary rows never enter this branch, so their calls stay byte-identical.
	feature := zinc.IsFeatureRow(data)
	var fx *featureState
	if feature {
		if attemptID == "" {
			// zinc bound no attempt to a feature row: no fence can be taken, so nothing is paid
			c.logger.Error().Ctx(ctx).Str("bookingId", data.Id.String()).Msg("Feature booking came back from buying without an attempt id, releasing the seat instead of buying")
			c.cleanupSeat(ctx, "feature booking without attempt id", ktmbTokens{userData, bookingData}, ktmbTokens{userData, bookingData})
			return nil
		}
		fx = &featureState{payToken: uuid.NewString()}
	}

	if attemptID != "" {
		if serr := c.saveAttempt(ctx, data.Id.String(), attemptID, bookingData); serr != nil {
			// without the durable attempt record recovery cannot be made safe: do not
			// reach KTMB Buy/Pay. Treat it as a pre-purchase failure.
			c.logger.Error().Ctx(ctx).Err(serr).Str("bookingId", data.Id.String()).Msg("Could not persist the payment attempt, releasing the seat and recycling the booking instead of buying")
			c.cleanupSeat(ctx, "attempt not persisted", ktmbTokens{userData, bookingData}, ktmbTokens{userData, bookingData})
			if feature {
				c.payNotSent(ctx, data.Id, attemptID, fx.payToken)
				return nil
			}
			rctx, cancel := detached(ctx, revertAttemptTimeout)
			defer cancel()
			if e := c.forceRevertOnce(rctx, data.Id, attemptID); e != nil {
				c.logger.Error().Ctx(ctx).Err(e).Str("bookingId", data.Id.String()).Msg("Failed to revert booking to Pending (helium reverter cron recycles it after 5 min)")
			}
			return nil
		}
		if feature {
			// the grant token is durable BEFORE the grant is asked for: a recoverer that finds the
			// ticket linked to this attempt counts that link only together with it
			if terr := c.savePayToken(ctx, data.Id.String(), attemptID, fx.payToken); terr != nil {
				c.logger.Error().Ctx(ctx).Err(terr).Str("bookingId", data.Id.String()).Msg("Could not persist the pay token of a feature booking, releasing the seat instead of buying")
				c.cleanupSeat(ctx, "pay token not persisted", ktmbTokens{userData, bookingData}, ktmbTokens{userData, bookingData})
				c.payNotSent(ctx, data.Id, attemptID, fx.payToken)
				return nil
			}
		}
	}

	p := Passenger{
		FullName:       *data.Passenger.FullName,
		Gender:         *data.Passenger.Gender,
		PassportExpiry: fmt.Sprintf("%sT00:00:00", lib.ZincToHeliumDate(*data.Passenger.PassportExpiry)),
		PassportNumber: *data.Passenger.PassportNumber,
	}

	// don't log the passenger object (full name + passport number are PII)
	c.logger.Info().Str("date", date).Str("time", t).Str("dir", direction).Msg("Buying for reserved booking")
	var intent *payIntent
	hooks := BuyHooks{
		BeforePay: func(hctx context.Context) error {
			in, e := c.beginPayIntent(hctx, data.Id, direction, date, t, p, attemptID)
			intent = in
			return e
		},
	}
	var ex []recoverExtra
	if feature {
		// pay fence: after the pay intent is durable and BEFORE KTMB Pay, ONE call to
		// machine/paying. Pay only on a 2xx; anything else (or no answer) withdraws the
		// intent and the buy aborts as a pre-payment failure, which reports pay-not-sent.
		ex = []recoverExtra{{Feature: true, PayToken: fx.payToken}}
		hooks = BuyHooks{
			Feature: true,
			BeforePay: func(hctx context.Context) error {
				in, e := c.beginPayIntent(hctx, data.Id, direction, date, t, p, attemptID, ex...)
				intent = in
				if e != nil {
					return e
				}
				if e := c.grantPayFence(hctx, data.Id, attemptID, fx.payToken); e != nil {
					c.cleanPayIntent(hctx, intent, data.Id)
					intent = nil
					return e
				}
				return nil
			},
			AfterComplete: func(hctx context.Context, bookingNo, ticketNo string) error {
				return c.recordEvidenceNow(hctx, data.Id, attemptID, fx, bookingNo, ticketNo, t, func(dctx context.Context) error {
					qerr := c.queueEvidencePending(dctx, data.Id, direction, date, t, p, bookingNo, ticketNo, attemptID, fx)
					if qerr == nil {
						return nil
					}
					// the queue could not take it either: the pay intent itself carries the numbers
					c.logger.Error().Ctx(dctx).Err(qerr).Str("bookingId", data.Id.String()).Msg("Feature queue could not take the ticket numbers, storing them in the pay intent")
					pi, kerr := c.keepNumbersInIntent(dctx, intent, data.Id, direction, date, t, p, bookingNo, ticketNo, attemptID, fx)
					intent = pi
					return kerr
				})
			},
		}
	}
	purchase, err := c.buyer.Buy(ctx, userData, bookingData, p, direction, date, t, hooks)
	if err != nil {
		var conflictErr *ConflictError
		var purchasedErr *PurchasedError
		var revertErr *RevertError
		var prePayErr *PrePayError
		var uncertainErr *UncertainError
		switch {
		case errors.As(err, &revertErr):
			// transient failure that captured NO ticket (KTMB wallet cannot pay) —
			// release the KTMB reservation, raise the wallet-low hold and put the
			// booking back to Pending. Safe: no ticket exists. Never errors.
			if feature {
				// only the payEnabled dry-run fence reaches here for a feature row (any real Pay refusal is
				// uncertain): no Pay was sent, so the row aborts with the same token
				c.logger.Warn().Ctx(ctx).Err(err).Msg("Feature booking not paid (pay fence dry run), aborting the attempt")
				c.cleanPayIntent(ctx, intent, data.Id)
				c.abortFeature(ctx, "feature pay refused before Pay", data.Id, attemptID, fx, ktmbTokens{revertErr.UserData, revertErr.BookingData}, ktmbTokens{userData, bookingData})
				return nil
			}
			c.logger.Warn().Ctx(ctx).Err(err).Str("date", date).Str("time", t).Str("dir", direction).Msg("Transient buy failure, reverting booking to Pending")
			c.cleanPayIntent(ctx, intent, data.Id) // KTMB refused the Pay with a known answer: no money moved
			c.markNoPay(ctx, data.Id.String(), attemptID)
			return c.revertBooking(ctx, data.Id, ktmbTokens{revertErr.UserData, revertErr.BookingData}, ktmbTokens{userData, bookingData}, attemptID, !revertErr.Fenced)
		case errors.As(err, &conflictErr):
			// this passenger already holds a ticket for this slot — park the
			// booking for the recoverer and free the KTMB reservation
			c.logger.Warn().Ctx(ctx).Err(err).Str("date", date).Str("time", t).Str("dir", direction).Msg("Duplicate-passenger conflict, parking booking for recovery")
			pctx, pcancel := detached(ctx, parkTimeout)
			defer pcancel()
			c.markNoPay(pctx, data.Id.String(), attemptID) // SetPassenger refused: Pay was never reached
			return c.park(pctx, data.Id, direction, date, t, p, "", "", userData, bookingData, true, attemptID, false, ex...)
		case errors.As(err, &purchasedErr):
			// the KTMB purchase went through — never release; park with the ticket
			// identifiers so the recoverer can force-complete deterministically
			c.logger.Warn().Ctx(ctx).Err(err).Str("bookingNo", purchasedErr.BookingNo).Str("ticketNo", purchasedErr.TicketNo).Msg("Purchase captured but ticket retrieval failed, parking booking for recovery")
			pctx, pcancel := detached(ctx, parkTimeout)
			defer pcancel()
			c.markBooked(pctx, data.Id.String(), attemptID, purchasedErr.BookingNo)
			parkEx := ex
			if feature {
				parkEx = []recoverExtra{{Feature: true, PayToken: fx.payToken, EvidencePending: !fx.evidenceOK && purchasedErr.BookingNo != "" && purchasedErr.TicketNo != ""}}
			}
			perr := c.park(pctx, data.Id, direction, date, t, p, purchasedErr.BookingNo, purchasedErr.TicketNo, userData, bookingData, false, attemptID, false, parkEx...)
			if perr == nil && (!feature || fx.evidenceOK) {
				c.finishPayIntent(pctx, intent, data.Id)
			}
			return perr
		case errors.As(err, &prePayErr):
			// nothing was paid: release the seat (freshest tokens) on a context that
			// survives SIGTERM, then recycle the booking Buying -> Pending
			c.logger.Warn().Ctx(ctx).Err(err).Str("date", date).Str("time", t).Str("dir", direction).Msg("Failure before payment, releasing the seat and recycling the booking")
			if feature {
				// no Pay was sent: withdraw the intent (when the failing step left one), release
				// the seat and tell zinc with the SAME token (it clears the fence if the grant landed)
				c.cleanPayIntent(ctx, intent, data.Id)
				c.abortFeature(ctx, "pre-payment failure", data.Id, attemptID, fx, prePayErr.Tokens, ktmbTokens{userData, bookingData})
				return nil
			}
			c.markNoPay(ctx, data.Id.String(), attemptID)
			c.cleanupSeat(ctx, "pre-payment failure", prePayErr.Tokens, ktmbTokens{userData, bookingData})
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), revertAttemptTimeout)
			defer cancel()
			if e := c.forceRevertOnce(rctx, data.Id, attemptID); e != nil {
				c.logger.Error().Ctx(ctx).Err(e).Str("bookingId", data.Id.String()).Msg("Failed to revert booking to Pending (helium reverter cron recycles it after 5 min)")
			}
			return nil
		case errors.As(err, &uncertainErr):
			// Pay/Complete outcome unknown: the seat may be paid for. Never release;
			// park for the recoverer, which reconciles against KTMB's ticket list
			c.logger.Error().Ctx(ctx).Err(err).Str("stage", uncertainErr.Stage).Msg("Payment outcome uncertain, parking booking for reconciliation (seat NOT released)")
			pctx, pcancel := detached(ctx, parkTimeout)
			defer pcancel()
			c.markUncertain(pctx, data.Id.String(), attemptID)
			perr := c.park(pctx, data.Id, direction, date, t, p, "", "", userData, bookingData, false, attemptID, true, ex...)
			if perr == nil {
				c.finishPayIntent(pctx, intent, data.Id)
			}
			return perr
		default:
			c.logger.Error().Ctx(ctx).Err(err).Str("date", date).Str("time", t).Str("dir", direction).Msg("failed to buy")
			return err
		}
	}

	if feature {
		return c.finishFeature(ctx, data.Id, direction, date, t, p, purchase, userData, bookingData, attemptID, fx, intent)
	}

	// evidence linking this KTMB booking to the card attempt, kept before reporting to zinc
	c.markBooked(ctx, data.Id.String(), attemptID, purchase.BookingNo)
	err = c.completeWithZinc(ctx, data.Id, purchase.BookingNo, purchase.TicketNo, purchase.KtmbAmount, purchase.KtmbCurrency, purchase.PDF, attemptID)
	if err != nil {
		// the ticket is bought and paid for; losing this item would strand it —
		// park with the ticket identifiers instead of failing the queue handler
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingNo", purchase.BookingNo).Str("ticketNo", purchase.TicketNo).Msg("Failed to report completed ticket to zinc, parking booking for recovery")
		pctx, pcancel := detached(ctx, parkTimeout)
		defer pcancel()
		perr := c.park(pctx, data.Id, direction, date, t, p, purchase.BookingNo, purchase.TicketNo, userData, bookingData, false, attemptID, false)
		if perr == nil {
			c.finishPayIntent(pctx, intent, data.Id)
		}
		return perr
	}

	c.finishPayIntent(ctx, intent, data.Id)
	return nil
}

// completeWithZinc reports a captured ticket to zinc, retrying with backoff:
// the KTMB money is already spent, so this must not give up on a blip
func (c *Client) completeWithZinc(ctx context.Context, id openapi_types.UUID, bookingNo, ticketNo string, ktmbAmount float32, ktmbCurrency string, pdf []byte, attemptID string, ex ...completeExtra) error {
	stale := false
	err := retryBackoffCtx(ctx, c.buyerCfg.CompleteRetries, func(attempt int) error {
		err := c.completeOnce(ctx, id, bookingNo, ticketNo, ktmbAmount, ktmbCurrency, pdf, attemptID, ex...)
		if errors.Is(err, errCompleteStale) {
			stale = true // a stale answer is final: retrying cannot change it
			return nil
		}
		if err != nil {
			c.logger.Error().Ctx(ctx).Err(err).Int("attempt", attempt).Msg("Failed to mark booking as complete")
		}
		return err
	})
	if err == nil && stale {
		return errCompleteStale
	}
	return err
}

func (c *Client) completeOnce(ctx context.Context, id openapi_types.UUID, bookingNo, ticketNo string, ktmbAmount float32, ktmbCurrency string, pdf []byte, attemptID string, ex ...completeExtra) error {
	feature := len(ex) > 0 && ex[0].Feature
	fields := map[string]string{
		"ktmbAmount":   strconv.FormatFloat(float64(ktmbAmount), 'f', -1, 32),
		"ktmbCurrency": ktmbCurrency,
	}
	// card bookings: zinc refuses a complete that does not name the bound attempt
	if attemptID != "" {
		fields["attemptId"] = attemptID
	}
	if feature {
		// a feature row's own complete carries the grant token and names the ticket's train
		if ex[0].PayToken != "" {
			fields["payToken"] = ex[0].PayToken
		}
		if ex[0].Train != "" {
			fields["time"] = ex[0].Train
		}
	}
	contentType, rr, err := CreateForm(map[string]io.Reader{
		"file": bytes.NewReader(pdf),
	}, fields)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to create form")
		return err
	}
	if feature {
		ctx = zinc.Strict(ctx) // a feature row's completion is never taken from a redirect target
	}
	completed, err := c.zinc.PostApiVVersionBookingMachineCompleteIdWithBody(ctx, "1.0", id, &zinc.PostApiVVersionBookingCompleteIdParams{
		BookingNo: &bookingNo,
		TicketNo:  &ticketNo,
	}, contentType, rr)
	if err != nil {
		return err
	}
	defer completed.Body.Close()

	if completed.StatusCode != 200 {
		body, _ := io.ReadAll(completed.Body)
		if feature && zinc.IsStale(completed.StatusCode, body) {
			return errCompleteStale // NOT success for a feature row (§4.4)
		}
		if zinc.IsStaleAttempt(completed.StatusCode, body) {
			// a newer attempt owns the booking; completing would capture the wrong authorisation
			c.logger.Warn().Ctx(ctx).Str("bookingId", id.String()).Msg("Complete refused: stale payment attempt, not retrying")
			return nil
		}
		return fmt.Errorf("failed to mark booking as complete: status %d: %s", completed.StatusCode, safelog.Body(body))
	}
	return nil
}

// revert recycles a booking that failed for a transient, ticket-less reason
// (the KTMB e-wallet could not cover the fare at Pay), in this order:
//
//  1. release the KTMB reservation FIRST. SetPassenger already bound the
//     passport to it; left alive, every re-buy of this passenger on this train
//     is rejected as "Duplicated passport" until KTMB expires it, and those
//     rejections used to run the booking's recovery budget out into a
//     Duplicate refund. Releasing must not depend on zinc answering.
//  2. raise the "wallet low" hold flag so the recoverer holds bookings
//     instead of refunding them while the wallet is empty.
//  3. force-revert Buying -> Pending in zinc (force skips the 5-minute stuck
//     age the helium reverter cron needs; this booking has only just started
//     Buying). zinc's Revert stays guarded (Buying + uncaptured), so this can
//     never re-buy a booking that already holds a ticket.
//
// A failure in any step is logged, never returned: Pay failed, so no ticket or
// money is at risk, and returning an error would crash-loop the buyer while
// the wallet stays empty. A booking whose revert failed stays Buying and the
// helium reverter cron (every 5 min: zinc non-force revert of bookings stuck
// in Buying > 5 min) recycles it.
//
// latest are the KTMB tokens of the refused Pay (KTMB re-issues them at every
// step); the reservation is cancelled with those first and with the original
// queue tokens only if KTMB refuses that.
func (c *Client) revert(ctx context.Context, id openapi_types.UUID, latest, original ktmbTokens, attemptID string) error {
	return c.revertBooking(ctx, id, latest, original, attemptID, true)
}

// revertBooking is revert; raiseWalletLow=false for the dry-run pay fence, where
// KTMB was never asked to pay, so there is no evidence the wallet is low
func (c *Client) revertBooking(ctx context.Context, id openapi_types.UUID, latest, original ktmbTokens, attemptID string, raiseWalletLow bool) error {
	c.cleanupSeat(ctx, "ticket-less pay failure", latest, original)
	if raiseWalletLow {
		c.markWalletLow(ctx)
	}

	// exactly ONE force-revert, never retried: force skips zinc's age guard,
	// so a re-sent (or late-arriving) copy could land after this booking was
	// recycled and picked up again, and pull that NEWER purchase back to
	// Pending mid-payment. The helium reverter is the safe retry: its
	// non-force revert only touches bookings in Buying for > 5 minutes, which
	// a fresh attempt never is. The attempt is bounded so a hung zinc cannot
	// stall the queue.
	if err := c.forceRevertOnce(ctx, id, attemptID); err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", id.String()).Msg("Failed to revert booking to Pending (helium reverter cron recycles it after 5 min)")
		return nil
	}
	c.logger.Info().Ctx(ctx).Str("bookingId", id.String()).Msg("Booking reverted to Pending, held until the KTMB wallet can pay")
	return nil
}

// forceRevertOnce sends a single bounded force-revert to zinc
func (c *Client) forceRevertOnce(ctx context.Context, id openapi_types.UUID, attemptID string) error {
	actx, cancel := context.WithTimeout(ctx, revertAttemptTimeout)
	defer cancel()
	resp, err := c.zinc.PostApiVVersionBookingMachineRevertId(actx, "1.0", id, forceRevert, zinc.WithAttemptId(attemptID))
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if zinc.IsStaleAttempt(resp.StatusCode, body) {
		// a newer attempt owns the booking: nothing moved, nothing to retry
		c.logger.Warn().Ctx(ctx).Str("bookingId", id.String()).Msg("Revert refused: stale payment attempt, dropping")
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to revert booking: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	return nil
}

// ktmbTokens identify a KTMB reservation at one step of the buy flow
type ktmbTokens struct {
	UserData    string
	BookingData string
}

// revertAttemptTimeout bounds each zinc revert attempt
var revertAttemptTimeout = 30 * time.Second

// forceRevert adds force=true to zinc's revert call (the generated SDK
// predates the query parameter)
func forceRevert(_ context.Context, req *http.Request) error {
	q := req.URL.Query()
	q.Set("force", "true")
	req.URL.RawQuery = q.Encode()
	return nil
}

// defaultWalletLowHold applies when Buyer.WalletLowHoldMinutes is unset
const defaultWalletLowHold = 60 * time.Minute

// markWalletLow raises/refreshes the shared hold flag; best effort
func (c *Client) markWalletLow(ctx context.Context) {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return
	}
	ttl := time.Duration(c.buyerCfg.WalletLowHoldMinutes) * time.Minute
	if ttl <= 0 {
		ttl = defaultWalletLowHold
	}
	if err := walletlow.Mark(ctx, c.stateRedis.Client, ttl, time.Now()); err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to raise the KTMB wallet-low hold flag")
		return
	}
	c.logger.Warn().Ctx(ctx).Dur("hold", ttl).Msg("KTMB wallet is low: holding bookings (no Duplicate refunds) until it can pay again")
}

// park records a booking for recovery: it pushes an encrypted RecoverDto onto
// the recover queue FIRST (the durable record — when a purchase succeeded, the
// ticket identifiers live only here), then does a best-effort transition to
// Recovering (the recoverer drives the transition itself if this fails), then
// optionally releases the KTMB reservation (never when the purchase succeeded).
func (c *Client) park(ctx context.Context, id openapi_types.UUID, direction, date, t string, p Passenger,
	bookingNo, ticketNo, userData, bookingData string, release bool, attemptID string, uncertain bool, ex ...recoverExtra) error {
	if c.durableHook != nil {
		c.durableHook()
	}

	dto := c.recoverRecord(id, direction, date, t, p, bookingNo, ticketNo, attemptID, uncertain, c.now(), ex...)
	enc, err := c.recoverEncr.EncryptAny(dto)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to encrypt recover dto")
		return err
	}

	tracer := otel.Tracer(c.psm)
	if err = c.routeRecover(ctx, tracer, enc, dto); err != nil {
		// nothing more we can do — the money record could not be durably stored
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", id.String()).Str("bookingNo", bookingNo).Str("ticketNo", ticketNo).Str("queue", c.recovererCfg.QueueName).Bool("feature", dto.Feature).Msg("Failed to push recover dto after retries")
		return err
	}
	c.logger.Info().Ctx(ctx).Str("bookingId", id.String()).Str("queue", c.recovererCfg.QueueName).Msg("Booking recovery record queued")

	// transition to Recovering with retry so the booking leaves Buying promptly
	// (a booking left in Buying is only recovered via the queue item or the
	// manual `recover` command, since Buying cannot be safely auto-swept — it is
	// indistinguishable from an in-flight purchase). If this ultimately fails,
	// the recoverer drives Buying -> Recovering itself when it drains the queued
	// record.
	if err = c.transitionRecovering(ctx, id, attemptID); err != nil {
		c.logger.Warn().Ctx(ctx).Err(err).Str("bookingId", id.String()).Msg("Failed to transition booking to recovering after retries (recoverer will drive it from the queue)")
	}

	if release {
		// status-aware, with a durable pending release when KTMB cannot confirm
		c.cleanupSeat(ctx, "parked", ktmbTokens{userData, bookingData}, ktmbTokens{userData, bookingData})
	}
	return nil
}

// transitionRecovering moves the booking Buying -> Recovering with a short
// retry so it does not linger in the un-sweepable Buying state.
func (c *Client) transitionRecovering(ctx context.Context, id openapi_types.UUID, attemptID string) error {
	return retryBackoff(c.buyerCfg.ParkRetries, func(int) error {
		resp, err := c.zinc.PostApiVVersionBookingRecoveringId(ctx, "1.0", id, zinc.WithAttemptId(attemptID))
		if err != nil {
			return err
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == 200 {
			return nil
		}
		if zinc.IsStaleAttempt(resp.StatusCode, body) {
			c.logger.Warn().Ctx(ctx).Str("bookingId", id.String()).Msg("Recovering transition refused: stale payment attempt, dropping")
			return nil
		}
		return fmt.Errorf("transition to recovering: status %d: %s", resp.StatusCode, safelog.Body(body))
	})
}

// pushRecover pushes the encrypted recover record with a short retry, since it
// is the sole durable store of a captured ticket's identifiers
func (c *Client) pushRecover(ctx context.Context, tracer trace.Tracer, enc string) error {
	return retryBackoff(c.buyerCfg.ParkRetries, func(attempt int) error {
		_, err := c.stateRedis.QueuePush(ctx, tracer, c.recovererCfg.QueueName, enc)
		if err != nil {
			c.logger.Error().Ctx(ctx).Err(err).Int("attempt", attempt).Str("queue", c.recovererCfg.QueueName).Msg("Failed to push recover dto")
		}
		return err
	})
}

// release frees a KTMB reservation; a KTMB-side refusal is an error
func (c *Client) release(ctx context.Context, userData, bookingData string) error {
	if c.releaseFn != nil {
		return c.releaseFn(ctx, userData, bookingData)
	}
	res, err := c.buyer.Release(ctx, userData, bookingData)
	if err != nil {
		return err
	}
	// KTMB answers a refused cancel with HTTP 2xx + Status=false (same rule as
	// the prober); that reservation is still alive, so it is not "released"
	if !res.Status {
		return fmt.Errorf("KTMB refused to cancel the reservation: %v", safelog.Messages(res.Messages))
	}
	return nil
}

// saveAttempt durably records the attempt zinc bound at Buying, with the stable
// KTMB hold id, so recovery can find it after a lost queue item
func (c *Client) saveAttempt(ctx context.Context, bookingId, attemptID, bookingData string) error {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return nil
	}
	sctx, cancel := detached(ctx, parkTimeout)
	defer cancel()
	return attempt.Save(sctx, c.stateRedis.Client, bookingId, attemptID, holdID(bookingData), c.now())
}

// markUncertain persists the uncertain flag with the attempt, so a recovery
// item reconstructed after a lost queue item keeps it
func (c *Client) markUncertain(ctx context.Context, bookingId, attemptID string) {
	if attemptID == "" || c.stateRedis == nil || c.stateRedis.Client == nil {
		return
	}
	sctx, cancel := detached(ctx, parkTimeout)
	defer cancel()
	if err := attempt.MarkUncertain(sctx, c.stateRedis.Client, bookingId, attemptID, c.now()); err != nil {
		c.logger.Error().Err(err).Str("bookingId", bookingId).Msg("Failed to persist the uncertain-outcome flag")
	}
}

// markNoPay records, durably and explicitly, that this attempt never paid: the
// only evidence the recoverer accepts for "Pay never ran"
func (c *Client) markNoPay(ctx context.Context, bookingId, attemptID string) {
	if attemptID == "" || c.stateRedis == nil || c.stateRedis.Client == nil {
		return
	}
	sctx, cancel := detached(ctx, parkTimeout)
	defer cancel()
	if err := attempt.MarkNoPay(sctx, c.stateRedis.Client, bookingId, attemptID); err != nil {
		c.logger.Error().Err(err).Str("bookingId", bookingId).Msg("Failed to record that the attempt never paid")
	}
}

// markBooked records the KTMB booking number confirmed for the attempt: the
// evidence recovery needs to link a ticket on our KTMB account to the attempt
func (c *Client) markBooked(ctx context.Context, bookingId, attemptID, ktmbBookingNo string) {
	if attemptID == "" || ktmbBookingNo == "" || c.stateRedis == nil || c.stateRedis.Client == nil {
		return
	}
	sctx, cancel := detached(ctx, parkTimeout)
	defer cancel()
	if err := attempt.MarkBooked(sctx, c.stateRedis.Client, bookingId, attemptID, ktmbBookingNo); err != nil {
		c.logger.Error().Err(err).Str("bookingId", bookingId).Msg("Failed to record the KTMB booking number for the attempt")
	}
}
