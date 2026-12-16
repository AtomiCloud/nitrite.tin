package terminator

import (
	"context"
	"errors"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"io"
	"net/http"
	"strings"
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
	logger       *zerolog.Logger
	enrichConfig config.EnricherConfig

	activeStatuses    map[string]bool
	cancelledStatuses map[string]bool
}

// NewTerminator wires the terminator. zinc is the refund-amount reporter (best effort);
// confirm reports the KTMB cancellation (the only signal that makes a refund payable)
// and store is the durable STATE-cache record that lets that report be retried without
// ever re-running the cancel.
func NewTerminator(ktmb refundClient, s sessionProvider, zinc refundReporter, confirm confirmReporter, store *ConfirmStore, logger *zerolog.Logger, enrichConfig config.EnricherConfig, cfg config.TerminatorConfig) Terminator {
	return Terminator{
		ktmb:    ktmb,
		logger:  logger,
		session: s,
		zinc:    zinc,
		confirm: confirm,
		store:   store,

		activeStatuses:    statusSet(cfg.ActiveStatuses, defaultActiveStatuses),
		cancelledStatuses: statusSet(cfg.CancelledStatuses, defaultCancelledStatuses),
		enrichConfig:      enrichConfig,
	}
}

// ticketState is what KTMB's own status says about a listed ticket
type ticketState int

const (
	stateUnknown   ticketState = iota // an unfamiliar or pending status: never acted on
	stateActive                       // an explicitly known-active status: the only one a cancel may follow
	stateCancelled                    // an explicitly known cancelled/refunded status
)

// foundTicket is a ticket as KTMB lists it right now
type foundTicket struct {
	bookingData string
	ticketData  string
	state       ticketState
	status      string // the raw status, for the alert only
}

var errTicketNotFound = fmt.Errorf("ticket not found")

// errStatusUnknown: KTMB lists the ticket in a status that is neither a known-active nor a
// known-cancelled one (for example pending), so it is neither cancelled nor confirmed
var errStatusUnknown = fmt.Errorf("the KTMB ticket status is unknown or pending")

// errCancelInFlight: a cancel was sent moments ago and may still land
var errCancelInFlight = fmt.Errorf("a KTMB cancel was sent recently and may still be in flight")

// Default KTMB status vocabularies, overridable in config (terminator.activeStatuses /
// terminator.cancelledStatuses). Matching is exact (case-insensitive) on the ticket's
// status key or label, never a substring: anything else is unknown and is never acted on.
var (
	defaultActiveStatuses    = []string{"active", "confirmed", "booked", "paid", "issued", "valid"}
	defaultCancelledStatuses = []string{"cancelled", "canceled", "refunded", "voided", "void"}
)

// cancelSettle is how long a sent cancel is given to land before KTMB still showing the
// ticket active is read as "it did not happen"
var cancelSettle = 3 * time.Minute

func statusSet(configured, defaults []string) map[string]bool {
	list := configured
	if len(list) == 0 {
		list = defaults
	}
	out := map[string]bool{}
	for _, s := range list {
		out[strings.ToLower(strings.TrimSpace(s))] = true
	}
	return out
}

// classify reads the ticket's status key and label (and its trip's cancelled flag)
func (t *Terminator) classify(tripCancelled bool, key, label string) ticketState {
	k, l := strings.ToLower(strings.TrimSpace(key)), strings.ToLower(strings.TrimSpace(label))
	if tripCancelled || t.cancelledStatuses[k] || t.cancelledStatuses[l] {
		return stateCancelled
	}
	if t.activeStatuses[k] || t.activeStatuses[l] {
		return stateActive
	}
	return stateUnknown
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
							state:       t.classify(trip.IsCanceled, ticket.TicketStatusKey, ticket.TicketStatusLabel),
							status:      ticket.TicketStatusKey + "/" + ticket.TicketStatusLabel,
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
//
// Only the holder of the booking's cross-pod LEASE may talk to KTMB about it, so two
// terminator pods that overlap (a rolling update) can never both cancel. The lease is
// renewed while working; if it is lost mid-way the work is cancelled, and the next worker
// reconciles from KTMB's state before any re-cancel.
func (t *Terminator) advance(ctx context.Context, id openapi_types.UUID, seen Confirmation) {
	ls, ok, err := t.store.Acquire(ctx, id)
	if err != nil {
		t.logger.Warn().Err(err).Str("bookingId", id.String()).Msg("Could not take the termination lease; leaving it for the next sweep")
		return
	}
	if !ok {
		t.logger.Info().Str("bookingId", id.String()).Msg("Another worker holds this termination; leaving it to them")
		return
	}
	wctx, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go t.keepLease(wctx, cancel, ls, stopped)
	defer func() {
		cancel()
		<-stopped
		ls.Release(context.WithoutCancel(ctx))
	}()

	// act ONLY on the record as STATE holds it now: the copy the caller saw may be stale (a
	// worker that held the lease before us may have advanced it). If it cannot be read, or
	// has vanished, the state is unknown: never act on the stale copy, retry later.
	rec, ok, err := t.store.Get(ctx, id)
	if err != nil {
		t.logger.Error().Err(err).Str("alert", "terminator_state_unreadable").Str("bookingId", id.String()).
			Msg("ALERT: could not read the termination record; not acting on a stale copy, leaving it for the next sweep")
		return
	}
	if !ok {
		t.logger.Error().Str("alert", "terminator_record_missing").Str("bookingId", id.String()).
			Str("phase", seen.Phase).Msg("ALERT: the termination record is missing from STATE; not acting on a stale copy (a re-published job starts it again)")
		return
	}
	if rec.Acked || rec.Rejected {
		return // done: zinc has it, or it needs a human; never cancel again
	}
	if rec.Phase == PhaseConfirmed {
		t.settle(wctx, ls, rec)
		return
	}
	if err := t.cancelOrReconcile(wctx, ls, &rec); err != nil {
		rec.Attempts++
		rec.LastTry = time.Now().UTC()
		if e := ls.Put(context.WithoutCancel(ctx), rec); e != nil {
			t.logger.Warn().Err(e).Str("bookingId", id.String()).Msg("Failed to note the failed termination attempt")
		}
		t.logger.Error().Err(err).Str("bookingId", id.String()).Str("phase", rec.Phase).Int("attempts", rec.Attempts).
			Msg("Termination did not complete; it stays recorded and is retried by the sweep")
	}
}

// keepLease renews the lease until ctx ends; losing it cancels the work
func (t *Terminator) keepLease(ctx context.Context, cancel context.CancelFunc, ls *Lease, stopped chan struct{}) {
	defer close(stopped)
	tick := time.NewTicker(leaseTTL / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), leaseTTL/3)
			held, err := ls.Renew(rctx)
			rcancel()
			if err == nil && !held {
				t.logger.Error().Str("bookingId", ls.id.String()).Msg("The termination lease was lost; abandoning this attempt (the next worker reconciles from KTMB)")
				cancel()
				return
			}
		}
	}
}

// cancelOrReconcile reads KTMB's own state and acts on it:
//   - the ticket is already cancelled/refunded at KTMB: confirm it (no cancel);
//   - the ticket is still active: cancel it (recording the intent first);
//   - the ticket is not listed: if a cancel was already sent that is AMBIGUOUS
//     (cancelled-and-gone, or never existed) so it is never guessed: an alert and a retry.
func (t *Terminator) cancelOrReconcile(ctx context.Context, ls *Lease, rec *Confirmation) error {
	id := ls.id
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
	switch ticket.state {
	case stateCancelled:
		t.logger.Info().Str("bookingId", id.String()).Msg("KTMB shows the ticket already cancelled; confirming without cancelling")
		return t.confirmed(ctx, ls, rec)
	case stateUnknown:
		t.logger.Error().Str("alert", "ktmb_ticket_status_unknown").Str("bookingId", id.String()).
			Str("bookingNo", rec.BookingNo).Str("ticketNo", rec.TicketNo).Str("ktmbStatus", ticket.status).
			Msg("ALERT: KTMB lists the ticket in a status that is neither known-active nor known-cancelled; not cancelling and not confirming, retrying")
		return errStatusUnknown
	}
	// a known-active ticket: but if a cancel was sent moments ago it may still be in
	// flight (a stuck or lost-reply worker), so give it time to land before repeating it
	if rec.Phase == PhaseCancelling && !rec.SentAt.IsZero() && time.Since(rec.SentAt) < cancelSettle {
		t.logger.Info().Str("bookingId", id.String()).Msg("A cancel was sent recently; waiting for it to land before considering a repeat")
		return errCancelInFlight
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
	rec.SentAt = time.Now().UTC()
	if err := ls.Put(ctx, *rec); err != nil {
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
		_ = ls.Put(context.WithoutCancel(ctx), *rec)
		e := fmt.Errorf("failed to refund ticket: %+v", safelog.Messages(r.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(r.Messages)).Msg("Failed to refund ticket")
		return e
	}

	if err := t.confirmed(ctx, ls, rec); err != nil {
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
func (t *Terminator) confirmed(ctx context.Context, ls *Lease, rec *Confirmation) error {
	id := ls.id
	rec.Phase = PhaseConfirmed
	var lastErr error
	for attempt := 0; attempt < recordAttempts; attempt++ {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		err := ls.Put(rctx, *rec)
		cancel()
		if err == nil {
			t.settle(ctx, ls, *rec)
			return nil
		}
		if errors.Is(err, ErrLeaseLost) {
			lastErr = err
			break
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
