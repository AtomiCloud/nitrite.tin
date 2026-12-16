package buyer

import (
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"strings"
)

// ConflictError marks a KTMB rejection that means this passenger already holds
// a ticket for the slot. KTMB's SetPassenger wording is "Duplicated passport
// number for onward trip : <passport>." (matched via conflictPatterns). The
// booking should be parked for recovery instead of crash-looping the buyer.
type ConflictError struct {
	Messages []string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("ktmb conflict (duplicate passenger): %+v", safelog.Messages(e.Messages))
}

// RevertError marks a KTMB buy that failed for a transient reason that captured
// NO ticket (e.g. "wallet balance is insufficient" at Pay). The booking should
// be reverted Buying -> Pending to retry once the condition clears, rather than
// stranded in Buying.
type RevertError struct {
	Messages []string
	// UserData/BookingData are the KTMB tokens of the refused Pay (KTMB
	// re-issues them at each step), used to cancel the reservation
	UserData    string
	BookingData string
	// Fenced marks the buyer.payEnabled fence (dry run): Pay was never sent, so
	// the KTMB wallet was never asked and must not be reported low
	Fenced bool
}

func (e *RevertError) Error() string {
	return fmt.Sprintf("ktmb transient failure (revert to pending): %+v", safelog.Messages(e.Messages))
}

// PurchasedError marks a purchase that SUCCEEDED on KTMB (payment captured,
// booking confirmed) but whose ticket artifacts could not be retrieved. The
// ticket exists — callers must never treat this as a failed buy or release
// the reservation; recover deterministically via BookingNo/TicketNo.
type PurchasedError struct {
	BookingNo string
	TicketNo  string
	Cause     error
}

func (e *PurchasedError) Error() string {
	return fmt.Sprintf("ktmb purchase succeeded (booking %s, ticket %s) but ticket retrieval failed: %v", e.BookingNo, e.TicketNo, e.Cause)
}

func (e *PurchasedError) Unwrap() error {
	return e.Cause
}

func matchesConflict(patterns, messages []string) bool {
	for _, m := range messages {
		lm := strings.ToLower(m)
		for _, p := range patterns {
			if p != "" && strings.Contains(lm, strings.ToLower(p)) {
				return true
			}
		}
	}
	return false
}

// PrePayError marks a failure BEFORE any money moved at KTMB (BookStart or
// SetPassenger failed, or the buy was cancelled before Pay). The held seat is
// known to be unpaid, so the caller releases it (Tokens are the freshest
// KTMB tokens for the hold) and recycles the booking.
type PrePayError struct {
	Cause  error
	Tokens ktmbTokens
}

func (e *PrePayError) Error() string { return fmt.Sprintf("failure before payment: %v", e.Cause) }
func (e *PrePayError) Unwrap() error { return e.Cause }

// UncertainError marks a Pay or Complete call whose outcome is unknown (the
// request may have been captured). The seat must NOT be released; the booking
// is parked for the recoverer, which reconciles against KTMB's ticket list.
type UncertainError struct {
	Stage string
	Cause error
}

func (e *UncertainError) Error() string {
	return fmt.Sprintf("ktmb %s outcome uncertain: %v", e.Stage, e.Cause)
}
func (e *UncertainError) Unwrap() error { return e.Cause }

// tokensOr returns t, or fallback when t carries no booking data
func tokensOr(t, fallback ktmbTokens) ktmbTokens {
	if t.BookingData == "" {
		return fallback
	}
	if t.UserData == "" {
		t.UserData = fallback.UserData
	}
	return t
}
