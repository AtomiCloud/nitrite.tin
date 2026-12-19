package recoverer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/buyer"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

const zincDateTimeLayout = "02-01-2006 15:04:05"

// terminalStatuses are booking states the recoverer must never act on: either
// already resolved or already parked for a human.
var terminalStatuses = map[string]bool{
	"Completed":                 true,
	"Cancelled":                 true,
	"Refunded":                  true,
	"Duplicate":                 true,
	"Terminated":                true,
	"RequireManualIntervention": true,
}

// ProcessItem classifies and resolves one parked booking. An error return
// means "retry later" (the caller re-queues); nil means resolved or dropped.
func (c *Client) ProcessItem(ctx context.Context, dto lib.RecoverDto) error {
	_, err := c.processItem(ctx, dto)
	return err
}

// processItem is ProcessItem that also returns the item as it was RESOLVED (attempt
// id, uncertainty): a caller that requeues it must store that, not the bare item it
// started with, or every later pass would resolve it afresh and an exhausted park
// would send an empty attempt id forever.
func (c *Client) processItem(ctx context.Context, dto lib.RecoverDto) (lib.RecoverDto, error) {
	resolved := dto
	err := c.processInto(ctx, dto, &resolved)
	return resolved, err
}

// processInto does the work; *out always holds the item as resolved so far
func (c *Client) processInto(ctx context.Context, dto lib.RecoverDto, out *lib.RecoverDto) error {
	l := c.logger.With().Ctx(ctx).Str("bookingId", dto.BookingId).Str("date", dto.Date).Str("time", dto.Time).Str("dir", dto.Direction).Logger()

	booking, status, err := c.getBooking(ctx, dto.BookingId)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		if dto.Feature && (dto.BookingNo != "" || dto.TicketNo != "") {
			// the item holds the only copy of a paid ticket's numbers: never acknowledged on a missing booking
			return fmt.Errorf("feature recover item with ticket numbers: the booking read answered 404, retrying")
		}
		l.Warn().Msg("Booking no longer exists in zinc, dropping recover item")
		return nil
	}

	// load the attempt BEFORE any zinc write: an item of an older attempt must
	// never move a newer live attempt (Buying/Recovering/recycle/complete)
	if c.staleAttempt(ctx, dto) {
		if dto.Feature || (c.slotAware && c.attemptToken(ctx, dto) != "") {
			dto.Feature = true
			// the Redis pointer is advisory only (a delayed write of an older buyer can move it): proof is
			// downgraded only after zinc itself says this attempt is not the booking's current one
			cur, rerr := c.readMachine(ctx, dto.BookingId)
			if rerr != nil || cur == nil {
				return fmt.Errorf("feature recover item: the current attempt could not be confirmed with zinc, retrying")
			}
			if cur.PaymentAttemptId == nil || cur.PaymentAttemptId.String() != dto.AttemptId {
				// a feature item's ticket numbers are recorded with zinc before the drop
				return c.lateProof(ctx, l, dto, cur, "an older payment attempt than the booking's current one")
			}
			l.Warn().Str("attemptId", dto.AttemptId).Msg("Redis points at another attempt but zinc says this one is current: the pointer is ignored")
		} else {
			return c.dropStale(ctx, l, dto, "an older payment attempt than the booking's current one")
		}
	}
	dto = c.withAttempt(ctx, dto)
	var stale bool
	var mb *zinc.BookingPrincipalRes
	dto, stale, mb = c.zincRead(ctx, dto)
	// a multi-slot / party row is recognised by zinc's machine read (ordinary rows carry
	// none of the fields); an item that says it is one but cannot be confirmed retries
	// feature identity is carried from EVERY source: the machine read, the admin read, the item, and
	// the buyer's own attempt record (only a feature row ever has a pay token). A reconstructed item
	// whose machine read fails is never handled by the legacy recycle / duplicate path.
	feature := (mb != nil && zinc.IsFeatureRow(*mb)) || zinc.IsFeatureRow(booking.Principal) || dto.Feature
	if !feature && c.slotAware {
		// (with slotAware off no feature row is ever created: the legacy path is untouched)
		rec, ok, rerr := c.attemptRecord(ctx, dto)
		switch {
		case rerr != nil && mb == nil:
			// neither zinc nor Redis can say what this row is: never guess ordinary, never spend an attempt
			return &classifyRetryError{cause: fmt.Errorf("could not tell whether the booking is a feature row (machine read and attempt record failed): %w", rerr)}
		case rerr == nil && ok && rec.PayToken != "":
			feature = true
		}
	}
	if feature && mb == nil {
		return fmt.Errorf("feature recover item: the machine booking could not be read, retrying")
	}
	c.clearClassifyRetries(dto) // classification succeeded
	if feature {
		dto.Feature = true
	}
	if stale {
		if feature || dto.Feature {
			return c.lateProof(ctx, l, dto, mb, "a different live payment attempt than zinc reports")
		}
		return c.dropStale(ctx, l, dto, "a different live payment attempt than zinc reports")
	}
	*out = dto

	// an item rebuilt from zinc knows nothing the buyer knew about Pay. Unless Redis
	// positively shows the buyer never reached Pay (the attempt record exists and no
	// pay marker was left), the outcome is treated as uncertain from the first sighting,
	// so a lost Redis can never let a definitive scan miss recycle a possibly paid seat.
	dto = c.assumeUncertainIfReconstructed(ctx, dto)
	*out = dto

	bookStatus := ""
	if booking.Principal.Status != nil {
		bookStatus = *booking.Principal.Status
	}

	// already resolved elsewhere, or already parked for a human — nothing to do
	if terminalStatuses[bookStatus] {
		if feature {
			return c.lateProof(ctx, l, dto, mb, "a booking in status "+bookStatus)
		}
		l.Info().Str("status", bookStatus).Msg("Booking already resolved or parked, dropping recover item")
		return nil
	}

	// legacy corruption (booking rolled back to a non-completed status after its
	// reserve was already collected): the ledger already collected this booking's
	// reserve (BookingNo is only written by a committed Complete) —
	// force-completing again would double-collect. Park it.
	if booking.Principal.BookingNo != nil && *booking.Principal.BookingNo != "" {
		l.Error().Str("bookingNo", *booking.Principal.BookingNo).
			Msg("Booking has a captured ticket but non-completed status (legacy corruption), parking for manual intervention")
		return c.parkItem(ctx, dto, bookStatus)
	}

	// a Pending booking is back in the pipeline (recycled by a previous item, or
	// reverted by the helium reverter): a duplicated or delayed item for it must
	// not park it. Only an item carrying a proven ticket, or an uncertain outcome
	// no recycle has consumed, still needs a human.
	if bookStatus == "Pending" && dto.BookingNo == "" && (!dto.Uncertain || c.wasRecycled(ctx, dto)) {
		l.Warn().Msg("Booking is back in Pending and the item carries no proven ticket, dropping recover item")
		return nil
	}

	// the buyer queues the recover record first and transitions best-effort, so
	// a booking may still be in Buying — drive the transition ourselves
	if bookStatus == "Buying" {
		if err := c.markRecovering(ctx, dto.BookingId, dto.AttemptId); err != nil {
			if errors.Is(err, errStaleAttempt) {
				// a replacement attempt started between our read and the POST: an item
				// with a proven ticket still delivers it against its own attempt
				if feature {
					return c.lateProof(ctx, l, dto, nil, "a replacement attempt that started while this item was processed")
				}
				return c.dropStale(ctx, l, dto, "a replacement attempt that started while this item was processed")
			}
			l.Error().Err(err).Msg("Failed to transition booking to recovering")
			return err
		}
		bookStatus = "Recovering"
		if feature {
			// the fence may have been granted between the first read and now: decide on a fresh read
			fresh, rerr := c.readMachine(ctx, dto.BookingId)
			if rerr != nil || fresh == nil {
				return fmt.Errorf("feature recover item: the machine booking could not be re-read after recovering, retrying")
			}
			mb = fresh
		}
	}

	if bookStatus != "Recovering" {
		// e.g. Pending — unexpected for a queued recover item; a human decides
		l.Warn().Str("status", bookStatus).Msg("Unexpected status for recover item, parking for manual intervention")
		return c.parkItem(ctx, dto, bookStatus)
	}

	// a feature row whose pay fence was granted is never re-opened: it ends with a ticket
	// for this attempt (attempt-bound evidence) or a human ends it
	if feature && zinc.IsFenced(*mb) {
		return c.processFenced(ctx, l, dto, mb)
	}

	// deterministic path: the purchase is known to have succeeded
	if dto.BookingNo != "" && dto.TicketNo != "" {
		l.Info().Str("bookingNo", dto.BookingNo).Str("ticketNo", dto.TicketNo).Msg("Recover item carries ticket identifiers, force completing")
		return c.forceComplete(ctx, dto.BookingId, dto.BookingNo, dto.TicketNo, dto.AttemptId)
	}

	// the upcoming-ticket list cannot verify past departures — a human must
	target, err := time.ParseInLocation(zincDateTimeLayout, dto.Date+" "+dto.Time, c.loc)
	if err != nil {
		l.Error().Err(err).Msg("Failed to parse recover item date/time, parking for manual intervention")
		return c.parkItem(ctx, dto, bookStatus)
	}
	if target.Before(time.Now().In(c.loc)) {
		l.Warn().Msg("Departure already passed, cannot verify against KTMB, parking for manual intervention")
		return c.parkItem(ctx, dto, bookStatus)
	}

	matches, scanErr := c.scanOurAccountAll(ctx, target, dto.Direction, dto.PassportNumber)
	if len(matches) > 0 {
		// scanErr (if any) means the list may hold more matches than we saw;
		// resolveFound only lets that pass where acting on what we saw is safe
		return c.resolveFound(ctx, l, dto, matches, scanErr)
	}
	if scanErr != nil {
		// an inconclusive scan (empty/blank list, mutated pagination, unparseable
		// row) must never fall through to a refund — only a definitive not-found does
		l.Error().Err(scanErr).Msg("KTMB ticket scan inconclusive, will retry")
		return scanErr
	}

	// not on our account: the passenger holds this seat via another channel
	// (KTMB rejected our purchase as a duplicate passport, and a definitive scan
	// shows the ticket is not ours). Only a DEFINITIVE absence reaches here: an
	// inconclusive scan (empty/mutated list, unparseable row) returned an error
	// above and is retried, never refunded, so this can never act on a booking
	// whose ticket we actually hold. Before refunding as a duplicate, ask zinc
	// to recycle the booking back to Pending so the pipeline re-buys it — the
	// "duplicate passport" rejection is often transient (e.g. the conflicting
	// KTMB booking lapses); zinc holds the retry counter, and only once its cap
	// is exhausted (409) do we refund as a true duplicate.
	if c.uncertainHold(dto) {
		// the Pay/Complete that timed out may still be in flight at KTMB: a miss
		// in the ticket list proves nothing yet, and recycling would void the card
		l.Warn().Str("uncertainAt", dto.UncertainAt).Msg("Payment outcome was uncertain and the grace has not passed, not recycling yet")
		return &uncertainWaitError{since: dto.UncertainAt}
	}
	l.Warn().Msg("Ticket not on our KTMB account, requesting recycle before duplicate")
	return c.recycleOrDuplicate(ctx, l, dto.BookingId, true, dto.AttemptId)
}

// resolveFound decides what to do with the tickets for this passenger+slot
// found on our KTMB account (KTMB keeps cancelled bookings listed, so there can
// be more than one), based on which zinc booking — if any — records each, and
// on what KTMB says when asked to print it:
//
//   - a ticket no other booking records: print it. Live (a PDF) → it is this
//     booking's own uncaptured ticket → capture it. Confirmed cancelled →
//     treat like a released ticket. Anything else → retry.
//   - one recorded on a Completed booking → this booking is a true duplicate
//   - one recorded on a booking still in flight → wait (retry later)
//   - every ticket released (recorded on a Cancelled/Refunded/Terminated
//     booking, or unrecorded and confirmed cancelled) → once KTMB confirms
//     none is still live, recycle this booking to Pending so it is bought
//     afresh. zinc's Terminated does NOT prove the KTMB cancel landed (the
//     terminator can fail), so a still-live released ticket is left for a human
//     (retry → RequireManualIntervention), never recycled into a duplicate
//     refund and never captured (a late terminator run could still cancel it).
//
// partial (non-nil) means the scan was inconclusive somewhere, so matches may
// be incomplete: capturing a live match is still safe, but concluding "every
// ticket is released" is not.
func (c *Client) resolveFound(ctx context.Context, l zerolog.Logger, dto lib.RecoverDto, matches []foundTicket, partial error) error {
	slot, err := c.slotBookings(ctx, dto)
	if err != nil {
		return err
	}
	var unrecorded, released, live, completed []foundTicket
	var liveHolder, completedHolder *zinc.BookingPrincipalRes
	for _, m := range matches {
		holder := holderOf(slot, dto.BookingId, m.BookingNo)
		if holder == nil {
			unrecorded = append(unrecorded, m)
			continue
		}
		switch st := lib.Deref(holder.Status); {
		case st == "Completed":
			completed = append(completed, m)
			completedHolder = holder
		case releasedStatuses[st]:
			released = append(released, m)
		default:
			live = append(live, m)
			liveHolder = holder
		}
	}

	// unrecorded tickets: our own uncaptured ticket if KTMB still prints it
	deadUnrecorded := 0
	for _, m := range unrecorded {
		state, pdf, err := c.ticketState(ctx, m)
		if err != nil {
			return err
		}
		if state == ticketLive {
			if !c.attemptOwns(ctx, dto, m.BookingNo) {
				// a card booking may only be completed for the attempt that bought
				// THIS ticket; a live passenger/slot match can belong to an earlier
				// attempt, and completing would capture the wrong authorisation
				l.Error().Str("ktmbBookingNo", m.BookingNo).Str("attemptId", dto.AttemptId).
					Msg("No evidence links this live ticket to the booking's current card attempt, parking for manual intervention")
				return c.parkItem(ctx, dto, "Recovering")
			}
			l.Info().Str("ktmbBookingNo", m.BookingNo).Str("ktmbTicketNo", m.TicketNo).Msg("Found uncaptured ticket on our KTMB account, force completing")
			return c.completeBooking(ctx, dto.BookingId, m.BookingNo, m.TicketNo, dto.AttemptId, pdf)
		}
		l.Warn().Str("ktmbBookingNo", m.BookingNo).Msg("Unrecorded ticket on our KTMB account is cancelled, ignoring it")
		deadUnrecorded++
	}
	if len(completed) > 0 {
		// the ticket on our account already belongs to another zinc booking
		// (user double-booked) — this booking is a true duplicate
		l.Warn().Str("ktmbBookingNo", completed[0].BookingNo).Str("holderId", completedHolder.Id.String()).
			Msg("Ticket already claimed by another completed booking, marking duplicate")
		return c.markDuplicate(ctx, dto.BookingId, dto.AttemptId)
	}
	if len(live) > 0 {
		// recorded on a booking that is still in flight — never capture a
		// ticket another live booking may own; retry once it settles
		return fmt.Errorf("ticket %s is recorded on booking %s in status %q, waiting for it to settle",
			live[0].BookingNo, liveHolder.Id.String(), lib.Deref(liveHolder.Status))
	}
	if partial != nil {
		return fmt.Errorf("only cancelled/released tickets seen but the KTMB scan was inconclusive, will retry: %w", partial)
	}
	for _, m := range released {
		state, _, err := c.ticketState(ctx, m)
		if err != nil {
			return err
		}
		if state == ticketLive {
			l.Error().Str("ktmbBookingNo", m.BookingNo).Str("ktmbTicketNo", m.TicketNo).
				Msg("Ticket of a released booking is still live on KTMB (its cancel did not land), leaving for a human")
			return fmt.Errorf("ticket %s belongs to a released booking but is still live on KTMB; needs a human", m.BookingNo)
		}
	}
	// every ticket for this passenger+slot is cancelled on KTMB: the
	// duplicate-passport block came from those dead tickets — buy afresh. If
	// zinc refuses (budget spent / departure too close), park for a human:
	// the passenger holds no live ticket, so a Duplicate refund would be wrong.
	if c.uncertainHold(dto) {
		return &uncertainWaitError{since: dto.UncertainAt}
	}
	l.Warn().Int("releasedTickets", len(released)).Int("cancelledUnrecorded", deadUnrecorded).
		Msg("Only cancelled tickets on our account for this passenger+slot, recycling instead of capturing")
	return c.recycleOrDuplicate(ctx, l, dto.BookingId, false, dto.AttemptId)
}

// uncertainWaitError: the payment outcome is still inside its grace window, so the
// item waits. It is a normal state, not a failure: waiting must never spend the
// item's attempt budget (which ends in manual intervention).
type uncertainWaitError struct{ since string }

func (e *uncertainWaitError) Error() string {
	return fmt.Sprintf("payment outcome uncertain since %s: waiting before any recycle", e.since)
}

type ticketLiveness int

const (
	ticketLive ticketLiveness = iota
	ticketCancelled
)

// ktmbCancelledBody is what KTMB's PrintTicketPdf answers (HTTP 200, plain
// text) for a ticket that has been cancelled — observed on production
// 2026-11-12 for the incident's terminated ticket
const ktmbCancelledBody = "error when retrieving booking"

// isKtmbCancelled reports whether the body is exactly KTMB's cancelled answer
// (case/whitespace and the trailing period aside) — a page that merely
// contains the phrase is not trusted.
func isKtmbCancelled(body []byte) bool {
	b := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(string(body))), ".")
	return b == ktmbCancelledBody
}

// ticketState asks KTMB to print the ticket: a PDF means it is live; KTMB's
// known "cannot retrieve" answer means it is cancelled; anything else (print
// error, empty body, unknown page) is inconclusive and returned as an error so
// the caller retries — never guessed as cancelled.
func (c *Client) ticketState(ctx context.Context, m foundTicket) (ticketLiveness, []byte, error) {
	body, err := c.print(ctx, m.BookingNo, m.TicketNo)
	if err != nil {
		return 0, nil, fmt.Errorf("could not print ticket %s to check it: %w", m.BookingNo, err)
	}
	if isPDF(body) {
		return ticketLive, body, nil
	}
	if isKtmbCancelled(body) {
		return ticketCancelled, nil, nil
	}
	return 0, nil, fmt.Errorf("KTMB answered an unrecognised non-PDF for ticket %s (%s), will retry", m.BookingNo, safelog.Body(body))
}

// recycleOrDuplicate asks zinc to recycle a Recovering booking back to Pending
// (POST Booking/recover-revert/{id}). zinc owns the retry counter:
//   - 200 → booking is Pending again; the pipeline re-reserves it (subject to
//     the normal release cooldown). Done.
//   - 409 (recovery_retries_exhausted) → the retry budget is spent and nothing
//     changed; fall back to markDuplicate (refund, terminal) exactly as before.
//   - 400 → the booking state changed under us; drop the item — the sweep
//     re-derives from zinc if anything is still stuck.
//   - anything else (404 on an old zinc without the endpoint, 5xx, network)
//     → error, normal requeue path.
//
// refundAsDuplicate chooses the 409 fallback: true (the ticket is not on our
// account — the passenger holds it elsewhere) refunds as Duplicate; false (we
// KNOW the passenger holds no live ticket — every ticket we saw was cancelled)
// parks for a human instead, since a Duplicate refund would tell the customer
// "you already have a ticket" when they do not (zinc also answers 409 when the
// departure is too close to re-buy).
func (c *Client) recycleOrDuplicate(ctx context.Context, l zerolog.Logger, bookingId string, refundAsDuplicate bool, attemptId string) error {
	id, err := uuid.Parse(bookingId)
	if err != nil {
		return err
	}
	resp, err := c.zinc.PostApiVVersionBookingRecoverRevertId(ctx, "1.0", id, zinc.WithAttemptId(attemptId))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if zinc.IsStaleAttempt(resp.StatusCode, body) {
		// a newer attempt owns the booking: nothing moved. Drop; never refund or retry.
		l.Warn().Str("attemptId", attemptId).Msg("Recycle refused: stale payment attempt, dropping recover item")
		return nil
	}

	switch resp.StatusCode {
	case http.StatusOK:
		ev := l.Info()
		var b zinc.BookingPrincipalRes
		if json.Unmarshal(body, &b) == nil && b.RecoveryRetries != nil {
			ev = ev.Int32("recoveryRetries", *b.RecoveryRetries)
		}
		ev.Msg("Booking recycled Recovering -> Pending for another purchase attempt")
		c.markRecycled(ctx, bookingId, attemptId)
		return nil
	case http.StatusConflict:
		// zinc may report budget exhaustion before it evaluates the attempt: reload
		// the live attempt and re-check BEFORE any refund/park, so a newer attempt
		// is never marked Duplicate on the strength of an older item
		if cur, staleNow := c.withZincAttempt(ctx, lib.RecoverDto{BookingId: bookingId, AttemptId: attemptId}); staleNow {
			l.Warn().Str("attemptId", attemptId).Msg("Recycle budget answer for an older attempt, dropping recover item")
			return nil
		} else {
			attemptId = cur.AttemptId
		}
		// the recycle budget is spent — this is a true duplicate now; refund.
		// Sniff the problem type purely for logging: any 409 on this endpoint
		// means the cap (zinc changed nothing, the booking is still Recovering).
		if !refundAsDuplicate {
			l.Warn().Str("problem", problemTypeOf(body)).
				Msg("Recycle refused but the passenger holds no live ticket, parking for manual intervention")
			return c.markManualIntervention(ctx, bookingId, attemptId, "Recovering")
		}
		if c.holdForWallet(ctx) {
			// the KTMB wallet is (or just was) empty: the passport conflicts
			// that spent this budget are most likely our own unpaid holds, so a
			// Duplicate refund would be wrong — hold it for a human (admin
			// force-revert puts it back in the queue) instead
			l.Warn().Str("problem", problemTypeOf(body)).
				Msg("Recovery retries exhausted while the KTMB wallet is low, holding for manual intervention instead of Duplicate")
			return c.markManualIntervention(ctx, bookingId, attemptId, "Recovering")
		}
		l.Warn().Str("problem", problemTypeOf(body)).
			Msg("Recovery retries exhausted, marking duplicate")
		return c.markDuplicate(ctx, bookingId, attemptId)
	case http.StatusBadRequest:
		// state changed under us (no longer Recovering) — drop the item; the
		// sweep re-derives from zinc if the booking still needs attention
		l.Warn().Str("body", safelog.Body(body)).
			Msg("Recycle rejected: booking state changed under us, dropping recover item")
		return nil
	default:
		return fmt.Errorf("failed to recycle booking: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
}

// problemTypeOf extracts the RFC-7807 problem id from a zinc error body,
// tolerating any malformed payload (logging-only, never load-bearing). zinc
// sets "type" to an error-portal URL ending in the problem id (e.g.
// ".../v1/recovery_retries_exhausted") — or omits it entirely when the portal
// is disabled — so take the last path segment.
func problemTypeOf(body []byte) string {
	var problem struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(body, &problem); err != nil {
		return ""
	}
	if i := strings.LastIndex(problem.Type, "/"); i >= 0 {
		return problem.Type[i+1:]
	}
	return problem.Type
}

// scanOurAccount logs in to OUR KTMB account and scans its upcoming-ticket
// list for the passport at the target departure+direction — the one scan both
// the recovery path and the admin KTMB check use. (nil, nil) only on a
// definitive absence; any error is inconclusive (see findTicketIn).
func (c *Client) scanOurAccount(ctx context.Context, target time.Time, direction, passport string) (*foundTicket, error) {
	userData, err := c.session.Login(ctx, c.enricher.Email, c.enricher.Password)
	if err != nil {
		return nil, fmt.Errorf("failed to login to KTMB: %w", err)
	}
	return c.findTicket(ctx, userData, target, direction, passport)
}

// scanOurAccountAll is scanOurAccount returning every match (findTicketsIn)
func (c *Client) scanOurAccountAll(ctx context.Context, target time.Time, direction, passport string) ([]foundTicket, error) {
	if c.scanFn != nil {
		return c.scanFn(ctx, target, direction, passport)
	}
	userData, err := c.session.Login(ctx, c.enricher.Email, c.enricher.Password)
	if err != nil {
		return nil, fmt.Errorf("failed to login to KTMB: %w", err)
	}
	return c.findTickets(ctx, userData, target, direction, passport)
}

// print fetches a ticket's PDF from our KTMB account (printTicket overrides it
// in tests)
func (c *Client) print(ctx context.Context, bookingNo, ticketNo string) ([]byte, error) {
	if c.printTicket != nil {
		return c.printTicket(ctx, bookingNo, ticketNo)
	}
	userData, err := c.session.Login(ctx, c.enricher.Email, c.enricher.Password)
	if err != nil {
		return nil, err
	}
	return c.ktmb.PrintTicketContext(ctx, userData, bookingNo, ticketNo)
}

// forceComplete downloads the ticket PDF from KTMB and reports it to zinc
func (c *Client) forceComplete(ctx context.Context, bookingId, bookingNo, ticketNo, attemptId string, train ...string) error {
	pdf, err := c.print(ctx, bookingNo, ticketNo)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingNo", bookingNo).Msg("Failed to print ticket for force complete")
		return err
	}
	if !isPDF(pdf) {
		// KTMB answered 2xx with something that is not a ticket (an error body,
		// e.g. for a cancelled ticket). Uploading it only earns an opaque zinc
		// 500 ("Unknown file format"); fail here with what KTMB actually said.
		err := fmt.Errorf("KTMB did not return a ticket PDF for booking %s ticket %s (%s)", bookingNo, ticketNo, safelog.Body(pdf))
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingNo", bookingNo).Msg("Printed ticket is not a PDF, not completing")
		return err
	}
	return c.completeBooking(ctx, bookingId, bookingNo, ticketNo, attemptId, pdf, train...)
}

// isPDF reports whether b looks like a PDF document (magic "%PDF-", allowing
// leading whitespace or a UTF-8 BOM).
func isPDF(b []byte) bool {
	b = bytes.TrimLeft(bytes.TrimPrefix(b, []byte("\xef\xbb\xbf")), " \t\r\n")
	return bytes.HasPrefix(b, []byte("%PDF-"))
}

func (c *Client) completeBooking(ctx context.Context, bookingId, bookingNo, ticketNo, attemptId string, pdf []byte, train ...string) error {
	id, err := uuid.Parse(bookingId)
	if err != nil {
		return err
	}
	// card bookings: zinc refuses a complete that does not name the bound attempt
	fields := map[string]string{}
	if attemptId != "" {
		fields["attemptId"] = attemptId
	}
	// a feature row's completion names the ticket's train (zinc checks it against the accepted times)
	if len(train) > 0 && train[0] != "" {
		fields["time"] = train[0]
	}
	contentType, rr, err := buyer.CreateForm(map[string]io.Reader{
		"file": bytes.NewReader(pdf),
	}, fields)
	if err != nil {
		return err
	}
	if len(train) > 0 && train[0] != "" {
		ctx = zinc.Strict(ctx)
	}
	resp, err := c.zinc.PostApiVVersionBookingMachineCompleteIdWithBody(ctx, "1.0", id, &zinc.PostApiVVersionBookingCompleteIdParams{
		BookingNo: &bookingNo,
		TicketNo:  &ticketNo,
	}, contentType, rr)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		if zinc.IsStaleAttempt(resp.StatusCode, body) {
			// the ticket is real (we hold its numbers): this refusal must never consume
			// it. Keep it queued so it is retried / parked, and say so loudly.
			c.alertProvenTicket(ctx, lib.RecoverDto{BookingId: bookingId, AttemptId: attemptId, BookingNo: bookingNo, TicketNo: ticketNo}, "complete refused as stale attempt")
			return errProvenTicketNotParked
		}
		return fmt.Errorf("failed to complete booking: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	c.logger.Info().Ctx(ctx).Str("bookingId", bookingId).Str("bookingNo", bookingNo).Msg("Booking completed in zinc")
	return nil
}

// releasedStatuses are zinc states whose KTMB ticket has been (or is being)
// given back: a ticket recorded on such a booking is not capturable by another
var releasedStatuses = map[string]bool{
	"Cancelled":  true,
	"Refunded":   true,
	"Terminated": true,
}

// ticketHolder returns the OTHER zinc booking (same passenger and slot, any
// status) that records the KTMB booking number, or nil when none does.
func (c *Client) ticketHolder(ctx context.Context, dto lib.RecoverDto, ktmbBookingNo string) (*zinc.BookingPrincipalRes, error) {
	slot, err := c.slotBookings(ctx, dto)
	if err != nil {
		return nil, err
	}
	return holderOf(slot, dto.BookingId, ktmbBookingNo), nil
}

// holderOf picks, among the slot's bookings other than self that record the
// KTMB booking number, the holder by precedence independent of order:
// Completed (owns the ticket) > still in flight (may yet own it — wait) >
// released (ticket given back). nil when none records it.
func holderOf(slot []zinc.BookingPrincipalRes, selfId, ktmbBookingNo string) *zinc.BookingPrincipalRes {
	var live, released *zinc.BookingPrincipalRes
	for i := range slot {
		b := &slot[i]
		if b.Id.String() == selfId || b.BookingNo == nil || *b.BookingNo != ktmbBookingNo {
			continue
		}
		switch st := lib.Deref(b.Status); {
		case st == "Completed":
			return b
		case releasedStatuses[st]:
			if released == nil {
				released = b
			}
		default:
			if live == nil {
				live = b
			}
		}
	}
	if live != nil {
		return live
	}
	return released
}

// claimant returns the Completed zinc booking (same passenger and slot, which
// may be the checked booking itself) that records the KTMB booking number, or
// nil when none does — the admin KTMB check's "claimed by" answer.
func (c *Client) claimant(ctx context.Context, dto lib.RecoverDto, ktmbBookingNo string) (*zinc.BookingPrincipalRes, error) {
	slot, err := c.slotBookings(ctx, dto)
	if err != nil {
		return nil, err
	}
	for i := range slot {
		if slot[i].BookingNo != nil && *slot[i].BookingNo == ktmbBookingNo && lib.Deref(slot[i].Status) == "Completed" {
			return &slot[i], nil
		}
	}
	return nil, nil
}

// slotBookings returns every zinc booking (any status, including the booking
// itself) for this passenger+slot+direction.
func (c *Client) slotBookings(ctx context.Context, dto lib.RecoverDto) ([]zinc.BookingPrincipalRes, error) {
	// explicit Limit so a zinc default page size can't hide the claiming booking:
	// a miss here force-completes a ticket owned by another Completed booking,
	// collecting this booking's reserve for someone else's ticket (a §3.1
	// double-collect). The exact passport+slot+direction tuple yields a handful
	// at most, so a large cap suffices; a full page is treated as inconclusive.
	limit := int32(100)
	resp, err := c.zinc.GetApiVVersionBooking(ctx, "1.0", &zinc.GetApiVVersionBookingParams{
		PassportNumber: &dto.PassportNumber,
		Date:           &dto.Date,
		Time:           &dto.Time,
		Direction:      &dto.Direction,
		Limit:          &limit,
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("failed to search bookings for ticket holder: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	content, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var bookings []zinc.BookingPrincipalRes
	if err := json.Unmarshal(content, &bookings); err != nil {
		return nil, err
	}
	if len(bookings) >= int(limit) {
		// a full page could hide the holder on the next one — inconclusive
		return nil, fmt.Errorf("ticket holder search hit the %d-result cap, inconclusive", limit)
	}
	return bookings, nil
}

// listStuckBuying fetches bookings that sat in Buying for at least minutes: a
// buyer that paid but could not park (hard drain) leaves exactly this behind
func (c *Client) listStuckBuying(ctx context.Context, minutes int32) ([]zinc.BookingPrincipalRes, error) {
	buying := "Buying"
	limit := int32(100)
	var all []zinc.BookingPrincipalRes
	for skip := int32(0); ; skip += limit {
		s := skip
		resp, err := c.zinc.GetApiVVersionBooking(ctx, "1.0", &zinc.GetApiVVersionBookingParams{
			Status: &buying, StuckForMinutes: &minutes, Limit: &limit, Skip: &s,
		})
		if err != nil {
			return nil, err
		}
		content, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("failed to list stuck buying bookings: status %d: %s", resp.StatusCode, safelog.Body(content))
		}
		if readErr != nil {
			return nil, readErr
		}
		var page []zinc.BookingPrincipalRes
		if err := json.Unmarshal(content, &page); err != nil {
			return nil, err
		}
		all = append(all, page...)
		if int32(len(page)) < limit {
			break
		}
	}
	return all, nil
}

// defaultStuckBuyingMinutes applies when RecovererConfig.StuckBuyingMinutes is unset
const defaultStuckBuyingMinutes = 15

// listRecovering fetches every booking currently in Recovering status,
// paginating defensively (there should only ever be a handful).
func (c *Client) listRecovering(ctx context.Context) ([]zinc.BookingPrincipalRes, error) {
	recovering := "Recovering"
	limit := int32(100)
	var all []zinc.BookingPrincipalRes
	for skip := int32(0); ; skip += limit {
		s := skip
		resp, err := c.zinc.GetApiVVersionBooking(ctx, "1.0", &zinc.GetApiVVersionBookingParams{
			Status: &recovering,
			Limit:  &limit,
			Skip:   &s,
		})
		if err != nil {
			return nil, err
		}
		content, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("failed to list recovering bookings: status %d: %s", resp.StatusCode, safelog.Body(content))
		}
		if readErr != nil {
			return nil, readErr
		}
		var page []zinc.BookingPrincipalRes
		if err := json.Unmarshal(content, &page); err != nil {
			return nil, err
		}
		all = append(all, page...)
		if int32(len(page)) < limit {
			break
		}
	}
	return all, nil
}

// ReconstructDto rebuilds a recover item from a zinc booking (the sweep path
// and the manual `recover` command). It cannot know a captured-but-unreported
// ticket's KTMB numbers — zinc has none for such bookings — so
// BookingNo/TicketNo are left empty and the scan re-derives them.
func ReconstructDto(b zinc.BookingPrincipalRes) lib.RecoverDto {
	return lib.RecoverDto{
		BookingId:      b.Id.String(),
		Direction:      lib.Deref(b.Direction),
		Date:           lib.Deref(b.Date),
		Time:           lib.Deref(b.Time),
		FullName:       lib.Deref(b.Passenger.FullName),
		Gender:         lib.Deref(b.Passenger.Gender),
		PassportExpiry: safeHeliumExpiry(lib.Deref(b.Passenger.PassportExpiry)),
		PassportNumber: lib.Deref(b.Passenger.PassportNumber),
		AttemptId:      attemptIdOf(b),
		Feature:        zinc.IsFeatureRow(b),
		Reconstructed:  true,
	}
}

// attemptIdOf is the card attempt zinc bound to the booking, if it reports one
func attemptIdOf(b zinc.BookingPrincipalRes) string {
	if b.PaymentAttemptId == nil {
		return ""
	}
	return b.PaymentAttemptId.String()
}

// safeHeliumExpiry converts a zinc yyyy-mm-dd expiry to the KTMB
// dd-mm-yyyyT00:00:00 form, tolerating an empty/malformed value.
func safeHeliumExpiry(zincExpiry string) string {
	if len(strings.Split(zincExpiry, "-")) != 3 {
		return ""
	}
	return fmt.Sprintf("%sT00:00:00", lib.ZincToHeliumDate(zincExpiry))
}

func (c *Client) getBooking(ctx context.Context, bookingId string) (*zinc.BookingRes, int, error) {
	id, err := uuid.Parse(bookingId)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.zinc.GetApiVVersionBookingId(ctx, "1.0", id, &zinc.GetApiVVersionBookingIdParams{})
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, http.StatusNotFound, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, resp.StatusCode, fmt.Errorf("failed to get booking: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	content, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	var booking zinc.BookingRes
	if err := json.Unmarshal(content, &booking); err != nil {
		return nil, resp.StatusCode, err
	}
	return &booking, resp.StatusCode, nil
}

// errStaleAttempt: zinc refused a transition because the item's attempt is not current
var errStaleAttempt = errors.New("stale payment attempt")

func (c *Client) markRecovering(ctx context.Context, bookingId, attemptId string) error {
	return c.postStatus(ctx, bookingId, "recovering", func(ctx context.Context, version string, id uuid.UUID, eds ...zinc.RequestEditorFn) (*http.Response, error) {
		return c.zinc.PostApiVVersionBookingRecoveringId(ctx, version, id, append(eds, zinc.WithAttemptId(attemptId))...)
	})
}

// guarded sends the attempt id. A stale_attempt refusal comes back as
// errStaleAttempt (a newer attempt owns the booking, nothing moved): what that means
// depends on the item, so the CALLER decides. An item with a proven ticket is never
// dropped on it.
func (c *Client) guarded(ctx context.Context, bookingId, name, attemptId string,
	post func(ctx context.Context, version string, id uuid.UUID, reqEditors ...zinc.RequestEditorFn) (*http.Response, error)) error {
	err := c.postStatus(ctx, bookingId, name, func(ctx context.Context, version string, id uuid.UUID, eds ...zinc.RequestEditorFn) (*http.Response, error) {
		return post(ctx, version, id, append(eds, zinc.WithAttemptId(attemptId))...)
	})
	return err
}

// markDuplicate refunds as Duplicate. Only an item with NO proven ticket gets here
// (a proven one is completed), so a stale_attempt refusal drops it.
func (c *Client) markDuplicate(ctx context.Context, bookingId, attemptId string) error {
	err := c.guarded(ctx, bookingId, "duplicate", attemptId, c.zinc.PostApiVVersionBookingDuplicateId)
	if errors.Is(err, errStaleAttempt) {
		c.logger.Warn().Ctx(ctx).Str("bookingId", bookingId).Str("transition", "duplicate").Str("attemptId", attemptId).Msg("Transition refused: stale payment attempt, dropping recover item")
		return nil
	}
	return err
}

// markManualIntervention parks the booking for a human. expectedStatus is the
// status the decision was made in: zinc re-checks it inside the transition's own
// transaction, so a concurrent recycle (which keeps the attempt id current) can
// never have its freshly queued Pending booking parked by an older decision. A
// stale_status refusal drops the item: the sweep re-derives from zinc.
func (c *Client) markManualIntervention(ctx context.Context, bookingId, attemptId, expectedStatus string) error {
	return c.markManualInterventionDrop(ctx, bookingId, attemptId, expectedStatus)
}

// manualIntervention is markManualIntervention that tells whether zinc refused
// because the booking is no longer in expectedStatus (changed=true, nothing moved)
func (c *Client) manualIntervention(ctx context.Context, bookingId, attemptId, expectedStatus string) (changed bool, err error) {
	changed, _, err = c.manualInterventionX(ctx, bookingId, attemptId, expectedStatus)
	return changed, err
}

// manualInterventionX also reports stale=true when zinc refused because the item's
// attempt is no longer current (nothing moved). For an item with no proven ticket
// that means "a newer attempt owns the booking": dropped.
func (c *Client) manualInterventionX(ctx context.Context, bookingId, attemptId, expectedStatus string) (changed, stale bool, err error) {
	err = c.guarded(ctx, bookingId, "manual-intervention", attemptId, func(ctx context.Context, version string, id uuid.UUID, eds ...zinc.RequestEditorFn) (*http.Response, error) {
		return c.zinc.PostApiVVersionBookingManualInterventionId(ctx, version, id, append(eds, zinc.WithExpectedStatus(expectedStatus))...)
	})
	if errors.Is(err, errStateChanged) {
		c.logger.Warn().Ctx(ctx).Str("bookingId", bookingId).Str("expectedStatus", expectedStatus).Msg("Manual intervention refused: the booking is no longer in the status this decision was made in")
		return true, false, nil
	}
	if errors.Is(err, errStaleAttempt) {
		return false, true, nil
	}
	return false, false, err
}

// markManualInterventionDrop is markManualIntervention for callers with no proven
// ticket: a stale attempt means a newer attempt owns the booking, so it is dropped
func (c *Client) markManualInterventionDrop(ctx context.Context, bookingId, attemptId, expectedStatus string) error {
	_, stale, err := c.manualInterventionX(ctx, bookingId, attemptId, expectedStatus)
	if stale {
		c.logger.Warn().Ctx(ctx).Str("bookingId", bookingId).Str("transition", "manual-intervention").Str("attemptId", attemptId).Msg("Transition refused: stale payment attempt, dropping recover item")
		return nil
	}
	return err
}

// alertProvenTicket raises the alert for a proven ticket zinc will not take: it is
// kept (queued) and a human must reconcile it. Fields: ids only, never passenger data.
func (c *Client) alertProvenTicket(ctx context.Context, dto lib.RecoverDto, why string) {
	c.logger.Error().Ctx(ctx).Str("alert", "proven_ticket_unhandled").Str("bookingId", dto.BookingId).
		Str("attemptId", dto.AttemptId).Str("bookingNo", dto.BookingNo).Str("why", why).
		Msg("ALERT: a proven KTMB ticket could not be completed or parked; it stays queued and needs manual handling")
}

// provenTicket: the item carries KTMB booking AND ticket numbers: the ticket is KNOWN to exist
func provenTicket(dto lib.RecoverDto) bool { return dto.BookingNo != "" && dto.TicketNo != "" }

// errProvenTicketNotParked: a stale_status refusal of an item that carries a
// proven ticket. The item must NOT be dropped (it is the only proof the ticket
// exists): it is retried, which re-reads the booking and decides again.
var errProvenTicketNotParked = errors.New("booking moved before the proven ticket could be parked, retrying with a fresh read")

// parkItem is markManualIntervention for an item: it never lets a stale_status
// refusal consume an item that carries a proven ticket
func (c *Client) parkItem(ctx context.Context, dto lib.RecoverDto, expectedStatus string) error {
	changed, stale, err := c.manualInterventionX(ctx, dto.BookingId, dto.AttemptId, expectedStatus)
	if err != nil {
		return err
	}
	proven := provenTicket(dto)
	if stale {
		if !proven {
			c.logger.Warn().Ctx(ctx).Str("bookingId", dto.BookingId).Str("attemptId", dto.AttemptId).Msg("Transition refused: stale payment attempt, dropping recover item")
			return nil
		}
		// the attempt is not current but the ticket is real: park it with NO attempt
		// bound, if zinc allows that; otherwise it stays queued with an alert
		changed, stale, err = c.manualInterventionX(ctx, dto.BookingId, "", expectedStatus)
		if err != nil {
			c.alertProvenTicket(ctx, dto, "unbound park refused")
			return err
		}
		if stale || changed {
			c.alertProvenTicket(ctx, dto, "unbound park not accepted")
			return errProvenTicketNotParked
		}
		return nil
	}
	if changed && proven {
		return errProvenTicketNotParked
	}
	return nil
}

// errStateChanged: zinc refused a transition because the booking is not in the status the caller expected
var errStateChanged = errors.New("booking status changed")

func (c *Client) postStatus(ctx context.Context, bookingId, name string,
	post func(ctx context.Context, version string, id uuid.UUID, reqEditors ...zinc.RequestEditorFn) (*http.Response, error)) error {
	id, err := uuid.Parse(bookingId)
	if err != nil {
		return err
	}
	resp, err := post(ctx, "1.0", id)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		if zinc.IsStaleAttempt(resp.StatusCode, body) {
			return errStaleAttempt
		}
		// ONLY zinc's explicit 409 stale_status means "the booking moved on": any other
		// refusal (attempt_required, a validation 400, ...) is a real failure that must
		// be retried and escalate, never silently consume the item
		if name == "manual-intervention" && zinc.IsStaleStatus(resp.StatusCode, body) {
			return errStateChanged
		}
		return fmt.Errorf("failed to mark booking as %s: status %d: %s", name, resp.StatusCode, safelog.Body(body))
	}
	c.logger.Info().Ctx(ctx).Str("bookingId", bookingId).Str("transition", name).Msg("Booking transitioned in zinc")
	return nil
}

// withAttempt fills dto.AttemptId (and the uncertain-outcome flag) from the
// durable attempt store when the record does not carry them (a lost queue item
// reconstructed from zinc)
func (c *Client) withAttempt(ctx context.Context, dto lib.RecoverDto) lib.RecoverDto {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return dto
	}
	rec, ok, err := attempt.Get(ctx, c.stateRedis.Client, dto.BookingId, dto.AttemptId)
	if err != nil {
		c.logger.Error().Err(err).Str("bookingId", dto.BookingId).Msg("Failed to read the stored payment attempt")
		return dto
	}
	if dto.AttemptId == "" && rec.AttemptId != "" {
		dto.AttemptId = rec.AttemptId
	}
	if ok && rec.Uncertain && !dto.Uncertain {
		dto.Uncertain = true
		dto.UncertainAt = rec.UncertainAt.UTC().Format(time.RFC3339)
	}
	// the buyer's pay marker, written before KTMB Pay, covers wallet bookings and a
	// failed attempt-record write: a rebuilt item still knows when Pay began
	if !dto.Uncertain {
		if at, found, perr := payintent.At(ctx, c.stateRedis.Client, dto.BookingId, dto.AttemptId); perr != nil {
			c.logger.Error().Err(perr).Str("bookingId", dto.BookingId).Msg("Failed to read the pay marker")
		} else if found {
			dto.Uncertain = true
			dto.UncertainAt = at.UTC().Format(time.RFC3339)
		}
	}
	return dto
}

const recycledTTL = 2 * time.Hour

// recycledKey is per booking AND attempt: a later attempt of the same booking
// that also ends uncertain is a different episode and must not be suppressed
func recycledKey(bookingId, attemptId string) string {
	if attemptId == "" {
		attemptId = "-"
	}
	return "recovery:recycled:" + bookingId + ":" + attemptId
}

// markRecycled records that this attempt was just recycled to Pending, so a
// duplicated or delayed item for it is recognised as consumed. Best effort.
func (c *Client) markRecycled(ctx context.Context, bookingId, attemptId string) {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return
	}
	if err := c.stateRedis.Client.Set(ctx, recycledKey(bookingId, attemptId), time.Now().UTC().Format(time.RFC3339), recycledTTL).Err(); err != nil {
		c.logger.Warn().Err(err).Str("bookingId", bookingId).Msg("Failed to record the recycle")
	}
}

// wasRecycled reports whether the episode this item belongs to was already
// recycled. A card item is matched by its attempt. A wallet item has no attempt:
// it is consumed only when its Pay began before the recycle (a later Pay is a new episode).
func (c *Client) wasRecycled(ctx context.Context, dto lib.RecoverDto) bool {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return false
	}
	raw, err := c.stateRedis.Client.Get(ctx, recycledKey(dto.BookingId, dto.AttemptId)).Result()
	if err != nil {
		return false
	}
	if dto.AttemptId != "" {
		return true
	}
	at, e1 := time.Parse(time.RFC3339, raw)
	began, e2 := time.Parse(time.RFC3339, dto.UncertainAt)
	return e1 == nil && e2 == nil && !began.After(at)
}

// attemptOwns reports whether it is safe to complete this booking with the
// live KTMB ticket ktmbBookingNo. Wallet bookings (no attempt) are unchanged.
// A card booking needs evidence: the KTMB booking number recorded for its
// current attempt must be this ticket's.
func (c *Client) attemptOwns(ctx context.Context, dto lib.RecoverDto, ktmbBookingNo string) bool {
	if dto.AttemptId == "" {
		return true
	}
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return false
	}
	rec, ok, err := attempt.Get(ctx, c.stateRedis.Client, dto.BookingId, dto.AttemptId)
	return err == nil && ok && rec.KtmbBookingNo != "" && rec.KtmbBookingNo == ktmbBookingNo
}

// defaultUncertainGrace applies when RecovererConfig.UncertainGraceMinutes is unset
const defaultUncertainGrace = 60 * time.Minute

// uncertainHold is true while a Pay/Complete whose outcome was unknown is still
// inside its grace window: such a booking is excluded from recycling until
// reconciled (a ticket found, or the grace passes with the ticket absent)
func (c *Client) uncertainHold(dto lib.RecoverDto) bool {
	if !dto.Uncertain {
		return false
	}
	at, err := time.Parse(time.RFC3339, dto.UncertainAt)
	if err != nil {
		return true // cannot prove the grace passed
	}
	grace := time.Duration(c.config.UncertainGraceMinutes) * time.Minute
	if grace <= 0 {
		grace = defaultUncertainGrace
	}
	return time.Since(at) < grace
}

// dropStale ends an item of an old attempt. One that carries PROVEN KTMB booking
// and ticket numbers is NOT dropped: the ticket exists and was bought for that
// attempt, so it is delivered against it (zinc records it as an unpaid late
// ticket and never charges the newer attempt).
func (c *Client) dropStale(ctx context.Context, l zerolog.Logger, dto lib.RecoverDto, why string) error {
	if dto.BookingNo != "" && dto.TicketNo != "" {
		l.Warn().Str("attemptId", dto.AttemptId).Str("bookingNo", dto.BookingNo).Msg("Recover item of an older attempt carries a proven ticket, completing it against that attempt")
		return c.forceComplete(ctx, dto.BookingId, dto.BookingNo, dto.TicketNo, dto.AttemptId)
	}
	l.Warn().Str("attemptId", dto.AttemptId).Msg("Recover item belongs to " + why + ", dropping it")
	return nil
}

// withZincAttempt reconciles the item with zinc's tin-only machine read, the
// source of truth for the booking's current live card attempt: it fills a
// missing attempt id and the uncertain flag (a lost queue item reconstructed
// from zinc), and reports stale when the item names a different attempt. A
// failing or absent read leaves the item as the durable store described it.
func (c *Client) withZincAttempt(ctx context.Context, dto lib.RecoverDto) (lib.RecoverDto, bool) {
	dto, stale, _ := c.zincRead(ctx, dto)
	return dto, stale
}

// zincRead is withZincAttempt that also returns the machine read it made (nil when
// zinc did not answer 200), so a caller sees the multi-slot fields without a second read.
func (c *Client) zincRead(ctx context.Context, dto lib.RecoverDto) (lib.RecoverDto, bool, *zinc.BookingPrincipalRes) {
	id, err := uuid.Parse(dto.BookingId)
	if err != nil || c.zinc == nil {
		return dto, false, nil
	}
	resp, err := c.zinc.GetApiVVersionBookingMachineBookingId(ctx, "1.0", id)
	if err != nil {
		c.logger.Warn().Err(err).Str("bookingId", dto.BookingId).Msg("zinc machine booking read failed, using the stored attempt")
		return dto, false, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return dto, false, nil
	}
	var p zinc.BookingPrincipalRes
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return dto, false, nil
	}
	if p.PaymentAttemptId != nil {
		cur := p.PaymentAttemptId.String()
		if dto.AttemptId != "" && dto.AttemptId != cur {
			return dto, true, &p
		}
		dto.AttemptId = cur
	}
	flagged := p.PaymentAttemptUncertain != nil && *p.PaymentAttemptUncertain
	if flagged || p.PaymentAttemptUncertainAt != nil {
		dto.Uncertain = true
		if p.PaymentAttemptUncertainAt != nil {
			// zinc's own time, kept when it is earlier than what the item carries
			zt := p.PaymentAttemptUncertainAt.UTC()
			if cur, err := time.Parse(time.RFC3339, dto.UncertainAt); err != nil || zt.Before(cur) {
				dto.UncertainAt = zt.Format(time.RFC3339)
			}
		} else if dto.UncertainAt == "" {
			dto.UncertainAt = c.firstUncertainAt(ctx, dto.BookingId, dto.AttemptId)
		}
	}
	return dto, false, &p
}

// firstUncertainAt is when the booking was first seen uncertain with no better
// timestamp (zinc reports the flag, not when it began). It is stored on first
// sight so the grace window runs from then, instead of restarting at every sweep.
func (c *Client) firstUncertainAt(ctx context.Context, bookingId, attemptId string) string {
	now := time.Now().UTC()
	if c.stateRedis != nil && c.stateRedis.Client != nil {
		at, err := payintent.SetIfAbsent(ctx, c.stateRedis.Client, bookingId, attemptId, now)
		if err == nil {
			return at.UTC().Format(time.RFC3339)
		}
		c.logger.Error().Err(err).Str("bookingId", bookingId).Msg("Failed to persist the first uncertain sighting, the grace restarts at this pass")
	}
	return now.Format(time.RFC3339)
}

// neverReachedPay is POSITIVE evidence that the buyer did not get to KTMB Pay for
// this card attempt: the buyer's explicit NoPay record is there, and no pay marker
// was left. Missing evidence is never evidence of absence (a lost marker, outbox or
// attempt record all look the same as "never paid"), so anything less is uncertain.
// A wallet item has no attempt record, so it can never prove this.
func (c *Client) neverReachedPay(ctx context.Context, dto lib.RecoverDto) bool {
	if dto.AttemptId == "" || c.stateRedis == nil || c.stateRedis.Client == nil {
		return false
	}
	if _, found, err := payintent.At(ctx, c.stateRedis.Client, dto.BookingId, dto.AttemptId); err != nil || found {
		return false
	}
	rec, ok, err := attempt.Get(ctx, c.stateRedis.Client, dto.BookingId, dto.AttemptId)
	return err == nil && ok && rec.NoPay
}

// staleAttempt reports whether the item belongs to an attempt that is no longer
// the booking's current one: acting on it (Buying -> Recovering, recycle,
// complete) could mutate a newer live attempt, so such items are dropped
func (c *Client) staleAttempt(ctx context.Context, dto lib.RecoverDto) bool {
	if dto.AttemptId == "" || c.stateRedis == nil || c.stateRedis.Client == nil {
		return false
	}
	cur, err := c.stateRedis.Client.HGet(ctx, "attempt:"+dto.BookingId, "current").Result()
	if err != nil || cur == "" {
		return false
	}
	return cur != dto.AttemptId
}

// assumeUncertainIfReconstructed: see ProcessItem. Idempotent: the first sighting is stored.
func (c *Client) assumeUncertainIfReconstructed(ctx context.Context, dto lib.RecoverDto) lib.RecoverDto {
	if dto.Reconstructed && !dto.Uncertain && !c.neverReachedPay(ctx, dto) {
		dto.Uncertain = true
		dto.UncertainAt = c.firstUncertainAt(ctx, dto.BookingId, dto.AttemptId)
	}
	return dto
}
