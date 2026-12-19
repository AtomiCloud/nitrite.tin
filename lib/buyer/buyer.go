package buyer

import (
	"context"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/rs/zerolog"
	"strings"
	"time"
)

type Buyer struct {
	ktmb             ktmb.Ktmb
	contactNumber    string
	logger           *zerolog.Logger
	sleepBuffer      int
	payEnabled       bool
	conflictPatterns []string
	revertPatterns   []string
}

func NewBuyer(k ktmb.Ktmb, logger *zerolog.Logger, contactNumber string, sleepBuffer int, conflictPatterns, revertPatterns []string, payEnabled bool) Buyer {
	return Buyer{
		payEnabled:       payEnabled,
		ktmb:             k,
		logger:           logger,
		contactNumber:    contactNumber,
		sleepBuffer:      sleepBuffer,
		conflictPatterns: conflictPatterns,
		revertPatterns:   revertPatterns,
	}
}

type PurchaseResult struct {
	PDF          []byte
	BookingNo    string
	TicketNo     string
	KtmbAmount   float32
	KtmbCurrency string
}

// BuyHooks are optional callbacks into the buy flow
type BuyHooks struct {
	// BeforePay runs after the pay fence and immediately before KTMB Pay. An error
	// aborts the purchase as a pre-payment failure (the seat is released): it is
	// where the caller makes its durable "Pay is about to run" records.
	BeforePay func(ctx context.Context) error
	// AfterComplete runs right after KTMB Complete answered with booking and ticket
	// numbers and BEFORE the ticket is printed (multi-slot feature rows: it writes the
	// verified evidence). It returns an error only when NO durable record of the numbers
	// exists (zinc did not commit and the fallback item was not written): the ticket is then not
	// printed or slept on, and the purchase is parked as purchased-but-unreported.
	AfterComplete func(ctx context.Context, bookingNo, ticketNo string) error
	// Feature marks a multi-slot / party booking: ANY Pay failure (including a known
	// revertPatterns refusal) is uncertain and never releases the seat, because once the
	// pay fence was granted the row is never re-opened for another train.
	Feature bool
}

func (c *Buyer) Buy(ctx context.Context, userData, bookingData string, p Passenger, direction, date, t string, hooks ...BuyHooks) (PurchaseResult, error) {

	sd := time.Duration(c.sleepBuffer) * time.Second
	c.logger.Info().Msg("Initialize booking...")
	orig := ktmbTokens{UserData: userData, BookingData: bookingData}
	start, err := c.ktmb.BookStartContext(ctx, userData, bookingData)
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to start booking process")
		return PurchaseResult{}, &PrePayError{Cause: err, Tokens: orig}
	}

	if !start.Status {
		e := fmt.Errorf("failed to start booking process: %+v", safelog.Messages(start.Messages))
		c.logger.Error().Err(e).Strs("errors", safelog.Messages(start.Messages)).Msg("Failed to start booking process")
		return PurchaseResult{}, &PrePayError{Cause: e, Tokens: orig}
	}
	// the freshest tokens KTMB has issued for this hold, used to cancel it on any pre-payment failure
	latest := tokensOr(ktmbTokens{UserData: start.Data.UserData, BookingData: start.Data.BookingData}, orig)

	c.logger.Info().Str("bookingExpiryDateTime", start.Data.BookingExpiryDateTime).Any("bookingExpiryTimeSpan", start.Data.BookingExpiryTimeSpan).Msg("KTMB hold expiry at BookStart")
	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Booking Complete. Sleeping to prevent overloading...")
	if e := pause(ctx, sd); e != nil {
		return PurchaseResult{}, &PrePayError{Cause: e, Tokens: latest}
	}
	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Sleep Complete. Setting Passenger...")

	if len(start.Data.Passengers) == 0 {
		// pre-payment: no money moved yet, so a plain error (retry) is safe
		e := fmt.Errorf("book start response carries no passengers: %+v", safelog.Messages(start.Messages))
		c.logger.Error().Err(e).Msg("Malformed book start response")
		return PurchaseResult{}, &PrePayError{Cause: e, Tokens: latest}
	}
	bd1 := start.Data.BookingData
	ud1 := start.Data.UserData
	pd := start.Data.Passengers[0].PassengerData

	passenger, err := c.ktmb.SetPassengerContext(ctx, ud1, bd1, []ktmb.PassengerReq{
		{
			ContactNo:          c.contactNumber,
			FullName:           p.FullName,
			Gender:             p.Gender,
			IsAddFavorite:      false,
			IsBuyInsurance:     false,
			IsSelf:             false,
			PassengerData:      pd,
			PassportExpiryDate: p.PassportExpiry,
			PassportNo:         p.PassportNumber,
			PnrData:            "",
			PnrNo:              "",
			TicketTypeID:       "Adult",
			Tickets: []ktmb.TicketReq{
				{
					PromoCode: "",
				},
			},
		},
	})
	if err != nil {
		c.logger.Error().Err(err).Str("date", date).Str("time", t).Str("dir", direction).Msg("Failed to set passenger")
		return PurchaseResult{}, &PrePayError{Cause: err, Tokens: latest}
	}
	latest = tokensOr(ktmbTokens{UserData: passenger.Data.UserData, BookingData: passenger.Data.BookingData}, latest)

	if !passenger.Status {
		if matchesConflict(c.conflictPatterns, passenger.Messages) {
			e := &ConflictError{Messages: passenger.Messages}
			c.logger.Error().Err(e).Strs("errors", safelog.Messages(passenger.Messages)).Str("date", date).Str("time", t).Str("dir", direction).Msg("Passenger conflict detected (duplicate passport)")
			return PurchaseResult{}, e
		}
		e := fmt.Errorf("failed to set passenger: %+v", safelog.Messages(passenger.Messages))
		c.logger.Error().Err(e).Strs("errors", safelog.Messages(passenger.Messages)).Str("date", date).Str("time", t).Str("dir", direction).Msg("Failed to set passenger")
		return PurchaseResult{}, &PrePayError{Cause: e, Tokens: latest}
	}

	c.logger.Info().Str("bookingExpiryDateTime", passenger.Data.BookingExpiryDateTime).Any("bookingExpiryTimeSpan", passenger.Data.BookingExpiryTimeSpan).Msg("KTMB hold expiry at SetPassenger")
	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Float32("walletBalance", passenger.Data.EWalletBalanceAmount).Float32("paymentAmount", passenger.Data.PaymentAmount).Msg("Passenger Set. Sleeping to prevent overloading...")
	if e := pause(ctx, sd); e != nil {
		return PurchaseResult{}, &PrePayError{Cause: e, Tokens: latest}
	}
	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Sleep Complete. Performing Payment...")

	bd2 := passenger.Data.BookingData
	ud2 := passenger.Data.UserData

	// Second buy fence, checked immediately before money moves. The reservation is
	// released and the booking reverted to Pending (RevertError) so nothing is
	// left held at KTMB.
	if !c.payEnabled {
		e := &RevertError{Messages: []string{"buyer.payEnabled is false: refusing to call KTMB Pay"}, UserData: ud2, BookingData: bd2, Fenced: true}
		c.logger.Warn().Str("date", date).Str("time", t).Str("dir", direction).Msg("buyer.payEnabled is false: KTMB Pay refused (reservation will be released)")
		return PurchaseResult{}, e
	}

	feature := false
	for _, h := range hooks {
		feature = feature || h.Feature
	}
	for _, h := range hooks {
		if h.BeforePay == nil {
			continue
		}
		if e := h.BeforePay(ctx); e != nil {
			c.logger.Error().Err(e).Msg("Pre-pay durable records could not be written, not paying")
			return PurchaseResult{}, &PrePayError{Cause: e, Tokens: latest}
		}
	}

	var pay ktmb.GenericRes[ktmb.PaymentRes]
	if feature {
		pay, err = c.ktmb.PayContextStrict(ctx, ud2, bd2, "KtmbEWallet", passenger.Data.PaymentAmount)
	} else {
		pay, err = c.ktmb.PayContext(ctx, ud2, bd2, "KtmbEWallet", passenger.Data.PaymentAmount)
	}
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to pay")
		// the request may have reached KTMB: never release, reconcile first
		return PurchaseResult{}, &UncertainError{Stage: "pay", Cause: err}
	}
	if !pay.Status {
		if !feature && matchesConflict(c.revertPatterns, pay.Messages) {
			e := &RevertError{Messages: pay.Messages, UserData: ud2, BookingData: bd2}
			c.logger.Warn().Err(e).Strs("errors", safelog.Messages(pay.Messages)).Str("date", date).Str("time", t).Str("dir", direction).Msg("Transient pay failure with no ticket bought (revertable)")
			return PurchaseResult{}, e
		}
		e := fmt.Errorf("failed to pay: %+v", safelog.Messages(pay.Messages))
		c.logger.Error().Err(e).Strs("errors", safelog.Messages(pay.Messages)).Msg("Failed to pay")
		return PurchaseResult{}, &UncertainError{Stage: "pay", Cause: e}
	}

	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Payment Complete. Sleeping to prevent overloading...")
	time.Sleep(sd)
	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Sleep Complete. Completing Purchase Flow...")

	bd3 := pay.Data.BookingData

	complete, err := c.ktmb.CompleteContext(ctx, ud2, bd3)
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to complete")
		return PurchaseResult{}, &UncertainError{Stage: "complete", Cause: err}
	}
	if !complete.Status {
		e := fmt.Errorf("failed to complete: %+v", safelog.Messages(complete.Messages))
		c.logger.Error().Err(e).Strs("errors", safelog.Messages(complete.Messages)).Msg("Failed to complete")
		return PurchaseResult{}, &UncertainError{Stage: "complete", Cause: e}
	}

	// the numbers exist in memory only until something durable holds them: a feature row's hook
	// writes the verified evidence (or a durable recover item) BEFORE the sleep and the print
	bookingNo, ticketNo, idErr := ticketIdsOf(complete.Data)
	if idErr == nil {
		for _, h := range hooks {
			if h.AfterComplete != nil {
				if e := h.AfterComplete(ctx, bookingNo, ticketNo); e != nil {
					c.logger.Error().Err(e).Str("bookingNo", bookingNo).Msg("Purchase succeeded but no durable record of the ticket exists, not printing; parking")
					return PurchaseResult{}, &PurchasedError{BookingNo: bookingNo, TicketNo: ticketNo, Cause: e}
				}
			}
		}
	}

	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Purchase flow completed. Sleeping to prevent overloading...")
	time.Sleep(sd)
	c.logger.Info().Int("sleepDuration", c.sleepBuffer).Msg("Sleep Complete. Printing Ticket...")

	if idErr != nil {
		// Complete reported success, so the payment IS captured — a malformed
		// response shape must park the booking (with whatever identifiers we
		// have), never panic or read as a failed buy: the popped queue item is
		// the only other record and it is already gone
		e := &PurchasedError{BookingNo: bookingNo, TicketNo: ticketNo, Cause: idErr}
		c.logger.Error().Err(idErr).Str("bookingNo", bookingNo).Msg("Purchase succeeded but complete response is malformed, parking for recovery")
		return PurchaseResult{}, e
	}

	ticket, err := c.ktmb.PrintTicketContext(ctx, complete.Data.UserData, bookingNo, ticketNo)
	if err != nil {
		// the purchase already succeeded — surface the ticket identifiers so the
		// caller can recover instead of treating this as a failed buy
		e := &PurchasedError{BookingNo: bookingNo, TicketNo: ticketNo, Cause: err}
		c.logger.Error().Err(err).Str("bookingNo", bookingNo).Str("ticketNo", ticketNo).Msg("Purchase succeeded but failed to print ticket")
		return PurchaseResult{}, e
	}

	// log ticket identifiers, not the passenger object — the latter carries the
	// full name + passport number (PII) into the log stream
	c.logger.Info().Str("bookingNo", bookingNo).Str("ticketNo", ticketNo).Str("date", date).Str("time", t).Str("dir", direction).Msg("Successfully purchased Ticket")
	return PurchaseResult{
		PDF:          ticket,
		BookingNo:    bookingNo,
		TicketNo:     ticketNo,
		KtmbAmount:   passenger.Data.PaymentAmount,
		KtmbCurrency: currencyOrDefault(passenger.Data.CurrencyCode, complete.Data.Booking.Payment.CurrencyCode, complete.Data.Booking.CurrencyCode),
	}, nil

}

func currencyOrDefault(values ...string) string {
	for _, value := range values {
		if currency := strings.ToUpper(strings.TrimSpace(value)); currency != "" {
			return currency
		}
	}
	return "MYR"
}

// ticketIdsOf extracts the booking/ticket identifiers from a successful
// Complete response without trusting its shape: by the time Complete reports
// Status=true the payment is captured, so a missing trips/tickets array must
// surface as an error the caller can park on — never an index panic, which
// would drop the sole in-process record of a paid ticket. The BookingNo is
// returned even when the ticket number is missing so recovery keeps whatever
// identifier exists.
func ticketIdsOf(complete ktmb.CompleteRes) (string, string, error) {
	bookingNo := complete.Booking.BookingNo
	if len(complete.Booking.Trips) == 0 || len(complete.Booking.Trips[0].Tickets) == 0 {
		return bookingNo, "", fmt.Errorf("complete response carries no trips/tickets (bookingNo %q)", bookingNo)
	}
	return bookingNo, complete.Booking.Trips[0].Tickets[0].TicketNo, nil
}

func (c *Buyer) Release(ctx context.Context, userData, bookingData string) (ktmb.GenericRes[*interface{}], error) {
	return c.ktmb.CancelContext(ctx, userData, bookingData)
}

// pause sleeps for d, returning early with the context's error when cancelled
func pause(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
