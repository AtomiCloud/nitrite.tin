package terminator

import (
	"context"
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
		enrichConfig: enrichConfig,
	}
}

func (t *Terminator) find(ctx context.Context, userData, bookingNo, ticketNo string, page int64) (string, string, error) {
	t.logger.Info().Int64("page", page).Msg("Listing tickets")
	first, err := t.ktmb.ListTicketContext(ctx, userData, page)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to list tickets")
		return "", "", err
	}
	if !first.Status {
		e := fmt.Errorf("failed to list tickets: %+v", safelog.Messages(first.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(first.Messages)).Msg("Failed to list tickets")
		return "", "", e
	}

	for _, booking := range first.Data.Bookings {
		if booking.BookingNo == bookingNo {
			for _, trip := range booking.Trips {
				for _, ticket := range trip.Tickets {
					if ticket.TicketNo == ticketNo {
						return booking.BookingData, ticket.TicketData, nil
					}
				}
			}
		}
	}

	if first.Data.TotalPage > page {
		return t.find(ctx, userData, bookingNo, ticketNo, page+1)
	}

	t.logger.Error().Msg("Ticket not found")
	return "", "", fmt.Errorf("ticket not found")

}

// Terminate cancels the ticket at KTMB and reports the confirmed cancellation to zinc.
//
// The cancellation report is what makes a card refund payable, so:
//   - it is sent ONLY after KTMB confirmed the cancel;
//   - it is persisted (STATE cache) BEFORE the job is considered done, and retried
//     until zinc acknowledges it (in-process now, then by DrainConfirmations);
//   - a retry reports the stored confirmation and NEVER cancels again;
//   - the refund AMOUNT is a separate, best-effort report that can never stand in for it.
func (t *Terminator) Terminate(ctx context.Context, termination BookingTermination) error {
	if t.store == nil {
		return fmt.Errorf("the cancellation store is not configured: refusing to cancel without a durable record")
	}
	// the cancel already ran for this booking: only the report is outstanding
	if c, ok, err := t.store.Get(ctx, termination.Id); err != nil {
		return fmt.Errorf("read the recorded cancellation: %w", err)
	} else if ok {
		t.logger.Info().Str("bookingId", termination.Id.String()).Msg("KTMB cancellation already confirmed for this booking; reporting it without cancelling again")
		if !c.Rejected && !c.Acked {
			t.settle(ctx, termination.Id, c)
		}
		return nil
	}

	t.logger.Info().Msg("Logging in")
	cred, err := t.session.Login(ctx, t.enrichConfig.Email, t.enrichConfig.Password)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to login")
		return err
	}
	t.logger.Info().Msg("Logging succeeded")

	t.logger.Info().Msg("Getting ticket information")
	bookingData, ticketData, err := t.find(ctx, cred, termination.BookingNo, termination.TicketNo, 1)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to get ticket information")
		return err
	}

	t.logger.Info().Msg("Obtain Refund Policy")
	refundPolicy, err := t.ktmb.GetRefundPolicyContext(ctx, cred, bookingData, ticketData)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to get refund policy")
		return err
	}
	if !refundPolicy.Status {
		e := fmt.Errorf("failed to get refund policy: %+v", safelog.Messages(refundPolicy.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(refundPolicy.Messages)).Msg("Failed to get refund policy")
		return e
	}
	t.logger.Info().Msg("Refunding Tickets")

	policyTicket, err := refundTicket(refundPolicy.Data, termination.TicketNo)
	if err != nil {
		t.logger.Error().Err(err).Msg("Refund policy did not contain the requested ticket")
		return err
	}
	r, err := t.ktmb.RefundTicketContext(ctx, cred, t.enrichConfig.Password, refundPolicy.Data.BookingData, policyTicket.TicketData)
	if err != nil {
		t.logger.Error().Err(err).Msg("Failed to refund tickets")
		return err
	}

	if !r.Status {
		e := fmt.Errorf("failed to refund ticket: %+v", safelog.Messages(r.Messages))
		t.logger.Error().Err(e).Strs("errors", safelog.Messages(r.Messages)).Msg("Failed to refund ticket")
		return e
	}

	// KTMB confirmed the cancel: persist that fact BEFORE anything else can fail
	conf, err := t.recordConfirmation(ctx, termination.Id)
	if err != nil {
		t.logger.Error().Err(err).Str("alert", "ktmb_cancellation_unrecorded").Str("bookingId", termination.Id.String()).
			Str("bookingNo", termination.BookingNo).Str("ticketNo", termination.TicketNo).
			Msg("ALERT: KTMB confirmed the cancel but it could not be recorded durably; the refund must be handled manually and the cancel must not be re-run")
		return fmt.Errorf("record the KTMB cancellation: %w", err)
	}
	// report it now; on any failure the record stays and DrainConfirmations retries
	t.settle(ctx, termination.Id, conf)

	// the refund amount is a separate best-effort fact; it can never signal cancellation
	amount, currency, ok := refundAmount(refundPolicy.Data, termination.TicketNo)
	if !ok {
		t.logger.Warn().
			Str("bookingId", termination.Id.String()).
			Str("bookingNo", termination.BookingNo).
			Str("ticketNo", termination.TicketNo).
			Msg("KTMB refund succeeded but refund policy had no usable amount; the amount is left to the backfill (the cancellation itself is reported)")
		return nil
	}
	if err := t.reportRefund(ctx, termination.Id, amount, currency); err != nil {
		t.logger.Warn().Err(err).
			Str("bookingId", termination.Id.String()).
			Str("bookingNo", termination.BookingNo).
			Str("ticketNo", termination.TicketNo).
			Msg("Reporting the refund amount to zinc failed; the backfill will supply it (the cancellation itself is reported)")
	}
	return nil
}

// recordConfirmation persists the confirmation, retrying a transient STATE failure
func (t *Terminator) recordConfirmation(ctx context.Context, id openapi_types.UUID) (Confirmation, error) {
	var lastErr error
	for attempt := 0; attempt < recordAttempts; attempt++ {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		c, err := t.store.Record(rctx, id, newRunID(), time.Now())
		cancel()
		if err == nil {
			return c, nil
		}
		lastErr = err
		time.Sleep(time.Duration(attempt+1) * recordBackoff)
	}
	return Confirmation{}, lastErr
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
