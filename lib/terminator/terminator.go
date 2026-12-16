package terminator

import (
	"context"
	"errors"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"github.com/rs/zerolog"
)

type refundClient interface {
	ListTicketContext(ctx context.Context, userData string, page int64) (ktmb.GenericRes[ktmb.TicketListRes], error)
	GetRefundPolicyContext(ctx context.Context, userData, bookingData, ticketData string) (ktmb.GenericRes[ktmb.RefundPolicyRes], error)
	RefundTicketContext(ctx context.Context, userData, password, bookingData, ticketData string) (ktmb.GenericRes[*interface{}], error)
}

type sessionProvider interface {
	Login(ctx context.Context, email, password string) (string, error)
}

type refundReporter interface {
	PostApiVVersionBookingIdKtmbRefund(ctx context.Context, version string, id openapi_types.UUID, body zinc.PostApiVVersionBookingIdKtmbRefundJSONBody, reqEditors ...zinc.RequestEditorFn) (*http.Response, error)
}

type Terminator struct {
	ktmb         refundClient
	session      sessionProvider
	zinc         refundReporter
	confirm      confirmReporter
	store        *ConfirmStore
	locks        *sync.Map // bookingId -> *sync.Mutex: one advance per booking at a time
	logger       *zerolog.Logger
	enrichConfig config.EnricherConfig
}

// NewTerminator wires the terminator. zinc is the refund-amount reporter (best effort);
// confirm reports the KTMB cancellation (the only signal that makes a refund payable)
// and store is the durable STATE-cache record that lets that report be retried without
// ever re-running the cancel.
func NewTerminator(ktmb refundClient, s sessionProvider, zinc refundReporter, confirm confirmReporter, store *ConfirmStore, logger *zerolog.Logger, enrichConfig config.EnricherConfig) Terminator {
	return Terminator{
		ktmb:         ktmb,
		logger:       logger,
		session:      s,
		zinc:         zinc,
		confirm:      confirm,
		store:        store,
		locks:        &sync.Map{},
		enrichConfig: enrichConfig,
	}
}

// foundTicket is a ticket as KTMB lists it right now
type foundTicket struct {
	bookingData string
	ticketData  string
	// cancelled: KTMB itself says this ticket (or its trip) is cancelled/refunded
	cancelled bool
}

var errTicketNotFound = fmt.Errorf("ticket not found")

// isCancelledLabel reads a KTMB status key/label: cancelled, refunded or voided
func isCancelledLabel(s string) bool {
	s = strings.ToLower(s)
	return strings.Contains(s, "cancel") || strings.Contains(s, "refunded") || strings.Contains(s, "void")
}

func (t *Terminator) find(ctx context.Context, userData, bookingNo, ticketNo string, page int64) (foundTicket, error) {
	t.logger.Info().Int64("page", page).Msg("Listing tickets")
	first, err := t.ktmb.ListTicketContext(ctx, userData, page)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to list tickets")
		return foundTicket{}, err
	}
	if !first.Status {
		e := fmt.Errorf("failed to list tickets: %+v", safelog.Messages(first.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(first.Messages)).Msg("Failed to list tickets")
		return foundTicket{}, e
	}

	for _, booking := range first.Data.Bookings {
		if booking.BookingNo == bookingNo {
			for _, trip := range booking.Trips {
				for _, ticket := range trip.Tickets {
					if ticket.TicketNo == ticketNo {
						return foundTicket{
							bookingData: booking.BookingData,
							ticketData:  ticket.TicketData,
							cancelled: trip.IsCanceled || isCancelledLabel(ticket.TicketStatusKey) ||
								isCancelledLabel(ticket.TicketStatusLabel),
						}, nil
					}
				}
			}
		}
	}

	if first.Data.TotalPage > page {
		return t.find(ctx, userData, bookingNo, ticketNo, page+1)
	}

	t.logger.Error().Msg("Ticket not found")
	return foundTicket{}, errTicketNotFound
}

// Terminate takes over one termination job.
//
// The job is first made durable in STATE (a record keyed by booking id, written
// BEFORE KTMB is touched), so everything after it survives a crash, a lost KTMB reply,
// a lost queue message or a restart: the record is resumed by DrainConfirmations. An
// error is returned only when that record cannot be written, in which case KTMB has not
// been touched and the job goes back to the queue.
//
// From there (see advance): the cancel is sent at most when KTMB itself shows the ticket
// still active; an ambiguous outcome is reconciled from KTMB's state, never repeated
// blindly; the confirmation is reported to zinc until acknowledged, and is never re-sent
// by re-cancelling; the refund AMOUNT is a separate best-effort fact.
func (t *Terminator) Terminate(ctx context.Context, termination BookingTermination) error {
	if t.store == nil {
		return fmt.Errorf("the cancellation store is not configured: refusing to cancel without a durable record")
	}
	rec, err := t.begin(ctx, termination)
	if err != nil {
		return fmt.Errorf("record the termination before cancelling: %w", err)
	}
	t.advance(ctx, termination.Id, rec)
	return nil
}

// begin durably claims the termination (the first record for a booking wins)
func (t *Terminator) begin(ctx context.Context, termination BookingTermination) (Confirmation, error) {
	var lastErr error
	for attempt := 0; attempt < recordAttempts; attempt++ {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		c, err := t.store.Begin(rctx, termination.Id, termination.BookingNo, termination.TicketNo, newRunID(), time.Now())
		cancel()
		if err == nil {
			return c, nil
		}
		lastErr = err
		time.Sleep(time.Duration(attempt+1) * recordBackoff)
	}
	return Confirmation{}, lastErr
}

// advance moves one recorded termination as far as it can go. It never returns an
// error: failures are recorded on the record and retried by the sweep.
func (t *Terminator) advance(ctx context.Context, id openapi_types.UUID, seen Confirmation) {
	mu := t.lock(id)
	mu.Lock()
	defer mu.Unlock()
	rec, ok, err := t.store.Get(ctx, id) // always act on the latest record
	if err != nil || !ok {
		rec = seen
	}
	if rec.Acked || rec.Rejected {
		return // done: zinc has it, or it needs a human; never cancel again
	}
	if rec.Phase == PhaseConfirmed {
		t.settle(ctx, id, rec)
		return
	}
	if err := t.cancelOrReconcile(ctx, id, &rec); err != nil {
		rec.Attempts++
		rec.LastTry = time.Now().UTC()
		if e := t.store.Put(context.WithoutCancel(ctx), id, rec); e != nil {
			t.logger.Warn().Err(e).Str("bookingId", id.String()).Msg("Failed to note the failed termination attempt")
		}
		t.logger.Error().Err(err).Str("bookingId", id.String()).Str("phase", rec.Phase).Int("attempts", rec.Attempts).
			Msg("Termination did not complete; it stays recorded and is retried by the sweep")
	}
}

func (t *Terminator) lock(id openapi_types.UUID) *sync.Mutex {
	m, _ := t.locks.LoadOrStore(id.String(), &sync.Mutex{})
	return m.(*sync.Mutex)
}

// cancelOrReconcile reads KTMB's own state and acts on it:
//   - the ticket is already cancelled/refunded at KTMB: confirm it (no cancel);
//   - the ticket is still active: cancel it (recording the intent first);
//   - the ticket is not listed: if a cancel was already sent that is AMBIGUOUS
//     (cancelled-and-gone, or never existed) so it is never guessed: an alert and a retry.
func (t *Terminator) cancelOrReconcile(ctx context.Context, id openapi_types.UUID, rec *Confirmation) error {
	t.logger.Info().Msg("Logging in")
	cred, err := t.session.Login(ctx, t.enrichConfig.Email, t.enrichConfig.Password)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to login")
		return err
	}
	t.logger.Info().Msg("Getting ticket information")
	ticket, err := t.find(ctx, cred, rec.BookingNo, rec.TicketNo, 1)
	if err != nil {
		if errors.Is(err, errTicketNotFound) && rec.Phase == PhaseCancelling {
			t.logger.Error().Str("alert", "ktmb_cancellation_ambiguous").Str("bookingId", id.String()).
				Str("bookingNo", rec.BookingNo).Str("ticketNo", rec.TicketNo).
				Msg("ALERT: a KTMB cancel was sent but the ticket is no longer listed, so it cannot be proven cancelled; not re-cancelling and not confirming, needs manual reconciliation")
		}
		t.logger.Error().Err(err).Msg("Failed to get ticket information")
		return err
	}
	if ticket.cancelled {
		t.logger.Info().Str("bookingId", id.String()).Msg("KTMB shows the ticket already cancelled; confirming without cancelling")
		return t.confirmed(ctx, id, rec)
	}

	t.logger.Info().Msg("Obtain Refund Policy")
	refundPolicy, err := t.ktmb.GetRefundPolicyContext(ctx, cred, ticket.bookingData, ticket.ticketData)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to get refund policy")
		return err
	}
	if !refundPolicy.Status {
		e := fmt.Errorf("failed to get refund policy: %+v", safelog.Messages(refundPolicy.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(refundPolicy.Messages)).Msg("Failed to get refund policy")
		return e
	}
	policyTicket, err := refundTicket(refundPolicy.Data, rec.TicketNo)
	if err != nil {
		t.logger.Error().Err(err).Msg("Refund policy did not contain the requested ticket")
		return err
	}

	// the point of no return: record that the cancel is being sent BEFORE sending it. If
	// that cannot be recorded KTMB is not called, so an unrecorded cancel never happens.
	rec.Phase = PhaseCancelling
	if err := t.store.Put(ctx, id, *rec); err != nil {
		rec.Phase = PhaseStarted
		return fmt.Errorf("record the cancel before sending it: %w", err)
	}
	t.logger.Info().Msg("Refunding Tickets")
	r, err := t.ktmb.RefundTicketContext(ctx, cred, t.enrichConfig.Password, refundPolicy.Data.BookingData, policyTicket.TicketData)
	if err != nil {
		// the outcome is unknown (the reply may be lost): stay in cancelling and reconcile
		t.logger.Error().Err(err).Msg("Failed to refund tickets; the outcome is unknown and will be reconciled from KTMB")
		return err
	}
	if !r.Status {
		// a definitive refusal: nothing was cancelled
		rec.Phase = PhaseStarted
		_ = t.store.Put(context.WithoutCancel(ctx), id, *rec)
		e := fmt.Errorf("failed to refund ticket: %+v", safelog.Messages(r.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(r.Messages)).Msg("Failed to refund ticket")
		return e
	}

	if err := t.confirmed(ctx, id, rec); err != nil {
		return err
	}

	// the refund amount is a separate best-effort fact; it can never signal cancellation
	amount, currency, ok := refundAmount(refundPolicy.Data, rec.TicketNo)
	if !ok {
		t.logger.Warn().
			Str("bookingId", id.String()).
			Str("bookingNo", rec.BookingNo).
			Str("ticketNo", rec.TicketNo).
			Msg("KTMB refund succeeded but refund policy had no usable amount; the amount is left to the backfill (the cancellation itself is reported)")
		return nil
	}
	if err := t.reportRefund(ctx, id, amount, currency); err != nil {
		t.logger.Warn().Err(err).
			Str("bookingId", id.String()).
			Str("bookingNo", rec.BookingNo).
			Str("ticketNo", rec.TicketNo).
			Msg("Reporting the refund amount to zinc failed; the backfill will supply it (the cancellation itself is reported)")
	}
	return nil
}

// confirmed records that KTMB confirmed the cancel and reports it to zinc. If it cannot
// be recorded the record stays in "cancelling", so the next sweep finds the ticket
// cancelled at KTMB and confirms it then.
func (t *Terminator) confirmed(ctx context.Context, id openapi_types.UUID, rec *Confirmation) error {
	rec.Phase = PhaseConfirmed
	var lastErr error
	for attempt := 0; attempt < recordAttempts; attempt++ {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		err := t.store.Put(rctx, id, *rec)
		cancel()
		if err == nil {
			t.settle(ctx, id, *rec)
			return nil
		}
		lastErr = err
		time.Sleep(time.Duration(attempt+1) * recordBackoff)
	}
	rec.Phase = PhaseCancelling
	t.logger.Error().Err(lastErr).Str("alert", "ktmb_cancellation_unrecorded").Str("bookingId", id.String()).
		Str("bookingNo", rec.BookingNo).Str("ticketNo", rec.TicketNo).
		Msg("ALERT: KTMB confirmed the cancel but the confirmation could not be recorded; the sweep will find the ticket cancelled at KTMB and confirm it, and the cancel is not re-run")
	return fmt.Errorf("record the KTMB cancellation: %w", lastErr)
}

var (
	recordAttempts = 4
	recordTimeout  = 5 * time.Second
	recordBackoff  = 200 * time.Millisecond
)

func refundAmount(policy ktmb.RefundPolicyRes, ticketNo string) (float32, string, bool) {
	var matched *ktmb.RefundPolicyTripTicketRes
	ticketCount := 0
	for _, trip := range policy.Trips {
		for i := range trip.Tickets {
			ticketCount++
			ticket := &trip.Tickets[i]
			if ticket.TicketNo == ticketNo {
				matched = ticket
			}
		}
	}
	if matched != nil && matched.RefundAmount > 0 {
		return matched.RefundAmount, normalizeCurrency(matched.CurrencyCode, policy.CurrencyCode), true
	}
	// TotalRefundAmount is an aggregate across the policy response. It is exact
	// for this booking only when KTMB omitted ticket details, or when the target
	// is the policy's sole ticket; using it for one ticket in a multi-ticket
	// policy would overstate that booking's refund.
	if policy.TotalRefundAmount > 0 && (ticketCount == 0 || (ticketCount == 1 && matched != nil)) {
		return policy.TotalRefundAmount, normalizeCurrency(policy.CurrencyCode), true
	}
	return 0, "", false
}

func refundTicket(policy ktmb.RefundPolicyRes, ticketNo string) (ktmb.RefundPolicyTripTicketRes, error) {
	var sole *ktmb.RefundPolicyTripTicketRes
	ticketCount := 0
	for _, trip := range policy.Trips {
		for i := range trip.Tickets {
			ticketCount++
			ticket := &trip.Tickets[i]
			if ticket.TicketNo == ticketNo {
				if ticket.TicketData == "" {
					return ktmb.RefundPolicyTripTicketRes{}, fmt.Errorf("refund policy ticket %q has no ticket data", ticketNo)
				}
				return *ticket, nil
			}
			sole = ticket
		}
	}
	// Some KTMB responses omit TicketNo after the caller already selected one.
	// A sole anonymous ticket is still unambiguous; an explicitly different or
	// multi-ticket response is not.
	if ticketCount == 1 && sole != nil && sole.TicketNo == "" && sole.TicketData != "" {
		return *sole, nil
	}
	return ktmb.RefundPolicyTripTicketRes{}, fmt.Errorf("refund policy does not contain ticket %q", ticketNo)
}

func normalizeCurrency(currencies ...string) string {
	for _, currency := range currencies {
		if value := strings.ToUpper(strings.TrimSpace(currency)); value != "" {
			return value
		}
	}
	return "MYR"
}

func (t *Terminator) reportRefund(ctx context.Context, id openapi_types.UUID, amount float32, currency string) error {
	if t.zinc == nil {
		return fmt.Errorf("zinc refund reporter is not configured")
	}
	resp, err := t.zinc.PostApiVVersionBookingIdKtmbRefund(ctx, "1.0", id, zinc.PostApiVVersionBookingIdKtmbRefundJSONBody{
		RefundAmount:   amount,
		RefundCurrency: currency,
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	return nil
}
