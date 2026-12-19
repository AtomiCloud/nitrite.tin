package recoverer

// Multi-slot / party ("feature") booking recovery: docs/plans/multi-slot-booking.md in
// nitrite.zinc (§4.4, §5). A feature row whose pay fence was granted (payStartedAt on
// zinc's machine read) is NEVER re-opened for another train: it ends with a ticket for
// that attempt (positive, attempt-bound evidence) or a human ends it. So for such a row
// the recoverer never recycles (recover-revert) and never marks it Duplicate; a miss
// after the grace, or a ticket it cannot tie to the attempt, parks it for manual
// intervention. Ordinary rows never reach this file: zinc's machine read carries none
// of the feature fields for them.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/attempt"
	"github.com/AtomiCloud/nitrite.tin/lib/featureq"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

const (
	defaultFeatureLease = 120 * time.Second
	featureClaimBatch   = 50
)

func (c *Client) featureQueue() *featureq.Queue {
	if c.featureQ != nil {
		return c.featureQ
	}
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return nil
	}
	return featureq.New(c.stateRedis.Client, c.config.FeatureQueueName)
}

func (c *Client) featureLease() time.Duration {
	if c.config.FeatureLeaseSeconds > 0 {
		return time.Duration(c.config.FeatureLeaseSeconds) * time.Second
	}
	return defaultFeatureLease
}

// featureBudget is the retry budget of one feature item
func (c *Client) featureBudget() int {
	if c.config.FeatureMaxAttempts > 0 {
		return c.config.FeatureMaxAttempts
	}
	if c.config.MaxAttempts > 0 {
		return c.config.MaxAttempts
	}
	return 5
}

// readMachine is GET Booking/machine/booking/{id}: the source of truth for the live
// attempt and, for a feature row, payStartedAt. nil when zinc does not answer 200.
func (c *Client) readMachine(ctx context.Context, bookingId string) (*zinc.BookingPrincipalRes, error) {
	id, err := uuid.Parse(bookingId)
	if err != nil || c.zinc == nil {
		return nil, err
	}
	resp, err := c.zinc.GetApiVVersionBookingMachineBookingId(ctx, "1.0", id)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, nil
	}
	var p zinc.BookingPrincipalRes
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return nil, err
	}
	return &p, nil
}

// getEvidence reads zinc's evidence records of the attempt
func (c *Client) getEvidence(ctx context.Context, bookingId, attemptId string) ([]zinc.AttemptEvidenceRes, error) {
	id, err := uuid.Parse(bookingId)
	if err != nil {
		return nil, err
	}
	resp, err := c.zinc.GetApiVVersionBookingMachineAttemptEvidenceId(ctx, "1.0", id, zinc.WithAttemptId(attemptId))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to read attempt evidence: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	return zinc.DecodeAttemptEvidence(body)
}

// verifiedEvidence is the first `verified` record of the attempt, if any
func verifiedEvidence(recs []zinc.AttemptEvidenceRes) *zinc.AttemptEvidenceRes {
	for i := range recs {
		if recs[i].Kind == zinc.EvidenceVerified && recs[i].KtmbBookingNo != "" && recs[i].KtmbTicketNo != "" {
			return &recs[i]
		}
	}
	return nil
}

// postEvidence records what was seen with zinc and waits for its 2xx: `verified` needs
// the grant (attemptId + payToken), anything else is `observed`. Append-only, no
// status guard, so it is always safe to send first.
func (c *Client) postEvidence(ctx context.Context, bookingId, attemptId, payToken, kind, bookingNo, ticketNo, train, source string) error {
	_, err := c.postEvidenceKind(ctx, bookingId, attemptId, payToken, kind, bookingNo, ticketNo, train, source)
	return err
}

// postEvidenceKind is postEvidence that also returns the kind zinc RECORDED. A 2xx for a `verified`
// request can still come back `observed` (contested ownership): only the returned kind counts, and a
// missing one is never read as verified.
func (c *Client) postEvidenceKind(ctx context.Context, bookingId, attemptId, payToken, kind, bookingNo, ticketNo, train, source string) (string, error) {
	id, err := uuid.Parse(bookingId)
	if err != nil {
		return "", err
	}
	editors := []zinc.RequestEditorFn{zinc.WithAttemptId(attemptId)}
	if kind == zinc.EvidenceVerified {
		editors = append(editors, zinc.WithPayToken(payToken))
	}
	resp, err := c.zinc.PostApiVVersionBookingMachineAttemptEvidenceId(ctx, "1.0", id, zinc.AttemptEvidenceReq{
		Kind: kind, KtmbBookingNo: bookingNo, KtmbTicketNo: ticketNo, Time: train, Source: source,
	}, editors...)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return "", fmt.Errorf("failed to record attempt evidence: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	var res zinc.AttemptEvidenceRes
	if jerr := json.Unmarshal(body, &res); jerr != nil || (res.Kind != zinc.EvidenceVerified && res.Kind != zinc.EvidenceObserved) {
		// a 2xx without a recognised kind proves nothing was recorded: the proof stays with the item
		return "", fmt.Errorf("attempt evidence answered 2xx without a recognised kind (%q): keeping the proof and retrying", res.Kind)
	}
	c.logger.Info().Ctx(ctx).Str("bookingId", bookingId).Str("asked", kind).Str("recorded", res.Kind).Str("source", source).Msg("Attempt evidence recorded in zinc")
	return res.Kind, nil
}

// trainOf is the attempt's train: for the current attempt zinc's attempt time wins over the item's
func trainOf(dto lib.RecoverDto, mb *zinc.BookingPrincipalRes) string {
	// only the CURRENT attempt's train may come from zinc's row (its Time moves with every new
	// attempt): stale or late evidence keeps the item's own train, that attempt's train
	current := mb != nil && mb.PaymentAttemptId != nil && mb.PaymentAttemptId.String() == dto.AttemptId
	if current && mb.Time != nil && *mb.Time != "" {
		return *mb.Time
	}
	return dto.Time
}

// lateProof handles an item whose booking is terminal or on another attempt. Before the
// usual drop it records what the item carries (booking and ticket numbers) with zinc and
// waits for the 2xx: a ticket must never vanish with its queue item. The grant holder's
// own item (current attempt + payToken) is `verified`, anything else `observed`. An item
// with no numbers has nothing to record.
func (c *Client) lateProof(ctx context.Context, l zerolog.Logger, dto lib.RecoverDto, mb *zinc.BookingPrincipalRes, why string) error {
	if dto.BookingNo == "" && dto.TicketNo == "" {
		l.Warn().Str("attemptId", dto.AttemptId).Msg("Feature recover item carries no ticket numbers and belongs to " + why + ", dropping it")
		return nil
	}
	kind, token := zinc.EvidenceObserved, ""
	if dto.PayToken != "" && verifiableKind(dto) && mb != nil && mb.PaymentAttemptId != nil && mb.PaymentAttemptId.String() == dto.AttemptId {
		kind, token = zinc.EvidenceVerified, dto.PayToken
	}
	if err := c.postEvidence(ctx, dto.BookingId, dto.AttemptId, token, kind, dto.BookingNo, dto.TicketNo, trainOf(dto, mb), "recoverer-late-proof"); err != nil {
		return err // retried: the item is not acknowledged before zinc holds the evidence
	}
	l.Warn().Str("attemptId", dto.AttemptId).Str("kind", kind).Msg("Feature recover item belongs to " + why + ", its ticket numbers are recorded as evidence and the item dropped")
	return nil
}

// processFenced resolves a feature row whose pay fence was granted and which the robot
// holds (Recovering). It can only END the row with a ticket (completion with
// attempt-bound evidence) or park it for a human; it never recycles or refunds.
func (c *Client) processFenced(ctx context.Context, l zerolog.Logger, dto lib.RecoverDto, mb *zinc.BookingPrincipalRes) error {
	train := trainOf(dto, mb)

	// the fence is the uncertainty: Pay may have reached KTMB at payStartedAt, whatever Redis remembers
	dto.Uncertain = true
	if mb.PayStartedAt != nil {
		at := mb.PayStartedAt.UTC()
		if cur, err := time.Parse(time.RFC3339, dto.UncertainAt); err != nil || at.Before(cur) {
			dto.UncertainAt = at.Format(time.RFC3339)
		}
	}

	// 1. zinc's own evidence of this attempt first: a `verified` record is enough to
	//    complete even when tin crashed before parking the ticket
	recs, err := c.getEvidence(ctx, dto.BookingId, dto.AttemptId)
	if err != nil {
		return err
	}
	verified := verifiedEvidence(recs)

	// 2. an item that carries the numbers KTMB Complete returned PLUS the grant token came from the
	//    grant holder (the buyer); zinc has no verified record yet (the buyer's write failed, or it
	//    parked before it): any worker writes it now
	if verified == nil && dto.BookingNo != "" && dto.TicketNo != "" && dto.PayToken != "" && verifiableKind(dto) {
		got, err := c.postEvidenceKind(ctx, dto.BookingId, dto.AttemptId, dto.PayToken, zinc.EvidenceVerified, dto.BookingNo, dto.TicketNo, train, "recoverer-evidence-pending")
		if err != nil {
			return err
		}
		if got != zinc.EvidenceVerified {
			// zinc recorded an OBSERVATION (contested ownership): never completed, a human decides
			l.Error().Str("recordedKind", got).Msg("zinc did not record the evidence as verified: parking for manual intervention, never completing")
			return c.parkItem(ctx, dto, "Recovering")
		}
		verified = &zinc.AttemptEvidenceRes{Kind: zinc.EvidenceVerified, KtmbBookingNo: dto.BookingNo, KtmbTicketNo: dto.TicketNo}
	}
	if verified != nil {
		l.Info().Str("bookingNo", verified.KtmbBookingNo).Msg("Verified evidence for the attempt, completing the feature booking")
		return c.forceComplete(ctx, dto.BookingId, verified.KtmbBookingNo, verified.KtmbTicketNo, dto.AttemptId, train)
	}

	// 3. numbers without the grant token: a Redis-only link is an observation, not proof
	// (a CANDIDATE a previous pass found but could not classify is NOT an observation: it goes through
	// the ownership checks again below)
	if dto.BookingNo != "" && dto.TicketNo != "" && dto.EvidenceKind != zinc.EvidenceCandidate {
		l.Error().Str("bookingNo", dto.BookingNo).Msg("Fenced feature item carries ticket numbers but no grant token: recording them as observed and parking for manual intervention")
		return c.observeAndPark(ctx, dto, train, dto.BookingNo, dto.TicketNo)
	}

	// 4. look on our KTMB account (the upcoming-ticket list cannot verify past departures)
	target, perr := time.ParseInLocation(zincDateTimeLayout, dto.Date+" "+train, c.loc)
	if perr != nil {
		target, perr = time.ParseInLocation(zincDateTimeLayout, dto.Date+" "+dto.Time, c.loc)
	}
	candidate := dto.EvidenceKind == zinc.EvidenceCandidate && dto.BookingNo != "" && dto.TicketNo != ""
	// after departure (or with an unreadable time) the upcoming-ticket list cannot be scanned, but a SAVED
	// candidate is still verified BY ID below (attempt link + grant token + printable ticket) and completed
	// when it proves out; only without a candidate is the row parked
	var matches []foundTicket
	var scanErr error
	if perr != nil || target.Before(time.Now().In(c.loc)) {
		if !candidate {
			if perr != nil {
				l.Error().Err(perr).Msg("Failed to parse the feature item date/time, parking for manual intervention")
			} else {
				l.Warn().Msg("Departure already passed, cannot verify against KTMB, parking the fenced feature booking for manual intervention")
			}
			return c.parkItem(ctx, dto, "Recovering")
		}
		l.Warn().Msg("Departure already passed with a saved ticket candidate: verifying it by id instead of scanning")
	} else {
		matches, scanErr = c.scanOurAccountAll(ctx, target, dto.Direction, dto.PassportNumber)
	}
	if candidate {
		// the candidate a previous pass found is re-evaluated even if this scan no longer lists it
		seen := false
		for _, m := range matches {
			seen = seen || m.BookingNo == dto.BookingNo
		}
		if !seen {
			matches = append(matches, foundTicket{BookingNo: dto.BookingNo, TicketNo: dto.TicketNo})
		}
	}
	if len(matches) == 0 {
		if scanErr != nil {
			l.Error().Err(scanErr).Msg("KTMB ticket scan inconclusive for a fenced feature booking, will retry")
			return scanErr
		}
		// a definitive miss proves nothing while Pay may still be in flight at KTMB
		if c.uncertainHold(dto) {
			l.Warn().Str("uncertainAt", dto.UncertainAt).Msg("Fenced feature booking: no ticket yet and the grace has not passed")
			return &uncertainWaitError{since: dto.UncertainAt}
		}
		l.Error().Msg("Fenced feature booking: no ticket on our KTMB account after the grace, parking for manual intervention (never recycled)")
		return c.parkItem(ctx, dto, "Recovering")
	}

	// a ticket whose ownership is positive: the buyer's own booking-number link for THIS
	// attempt, together with the attempt's grant token
	// the attempt record is read ONCE and a read ERROR is never "no token / no link": the candidate stays
	// unclassified and the pass is retried (only a clean absence means there is no link)
	rec, recOK, rerr := c.attemptRecord(ctx, dto)
	if rerr != nil {
		c.noteDiscovered(ctx, dto, train, matches[0].BookingNo, matches[0].TicketNo)
		return fmt.Errorf("could not read the attempt record, retrying with the candidate intact: %w", rerr)
	}
	token := dto.PayToken
	if token == "" && recOK {
		token = rec.PayToken
	}
	linked := func(ktmbBookingNo string) bool {
		return token != "" && recOK && dto.AttemptId != "" && rec.KtmbBookingNo != "" && rec.KtmbBookingNo == ktmbBookingNo
	}
	// the candidates linked to THIS attempt are evaluated FIRST, so an unrelated (cancelled, foreign)
	// ticket can never mask the live one that is ours
	ordered := make([]foundTicket, 0, len(matches))
	for _, m := range matches {
		if linked(m.BookingNo) {
			ordered = append(ordered, m)
		}
	}
	for _, m := range matches {
		if !linked(m.BookingNo) {
			ordered = append(ordered, m)
		}
	}
	// in memory from here on, UNCLASSIFIED: a transient failure below must not turn the candidate into
	// an observation (that would skip the ownership checks on the retry)
	c.noteDiscovered(ctx, dto, train, ordered[0].BookingNo, ordered[0].TicketNo)
	slot, serr := c.slotBookings(ctx, dto)
	if serr != nil {
		return serr
	}
	for _, m := range ordered {
		if !linked(m.BookingNo) {
			continue
		}
		if holder := holderOf(slot, dto.BookingId, m.BookingNo); holder != nil {
			continue // recorded on another booking: not provably ours, handled below
		}
		state, pdf, e := c.ticketState(ctx, m)
		if e != nil {
			return e
		}
		if state != ticketLive {
			continue
		}
		l.Info().Str("ktmbBookingNo", m.BookingNo).Msg("Ticket on our KTMB account is linked to this attempt and the buyer held its grant: recording verified evidence and completing")
		dto = c.persistDiscovered(ctx, dto, train, m.BookingNo, m.TicketNo, token, zinc.EvidenceVerified)
		got, e := c.postEvidenceKind(ctx, dto.BookingId, dto.AttemptId, token, zinc.EvidenceVerified, m.BookingNo, m.TicketNo, train, "recoverer-scan")
		if e != nil {
			return e
		}
		if got != zinc.EvidenceVerified {
			l.Error().Str("recordedKind", got).Msg("zinc did not record the evidence as verified: parking for manual intervention, never completing")
			return c.parkItem(ctx, dto, "Recovering")
		}
		return c.completeBooking(ctx, dto.BookingId, m.BookingNo, m.TicketNo, dto.AttemptId, pdf, train)
	}
	if scanErr != nil {
		// the matches may be incomplete (the page holding THIS attempt's live ticket may be missing):
		// never park on foreign evidence from an incomplete scan, retry with the candidate intact
		l.Warn().Err(scanErr).Msg("Fenced feature booking scan was partial, retrying before deciding")
		return scanErr
	}
	for _, m := range ordered {
		if holder := holderOf(slot, dto.BookingId, m.BookingNo); holder != nil {
			l.Error().Str("ktmbBookingNo", m.BookingNo).Str("holderId", holder.Id.String()).
				Msg("The ticket on our KTMB account is recorded on another booking: recording it as observed and parking for manual intervention")
			dto = c.persistDiscovered(ctx, dto, train, m.BookingNo, m.TicketNo, "", zinc.EvidenceObserved)
			return c.observeAndPark(ctx, dto, train, m.BookingNo, m.TicketNo)
		}
	}
	l.Error().Msg("A ticket for this passenger and train exists but nothing ties it to this attempt: recording it as observed and parking for manual intervention")
	dto = c.persistDiscovered(ctx, dto, train, ordered[0].BookingNo, ordered[0].TicketNo, "", zinc.EvidenceObserved)
	return c.observeAndPark(ctx, dto, train, ordered[0].BookingNo, ordered[0].TicketNo)
}

// observeAndPark records a ticket the recoverer saw (kind `observed`: never proof) with
// zinc, waits for its 2xx, and parks the row for a human. Fence, pin and guard stay.
func (c *Client) observeAndPark(ctx context.Context, dto lib.RecoverDto, train, bookingNo, ticketNo string) error {
	if err := c.postEvidence(ctx, dto.BookingId, dto.AttemptId, "", zinc.EvidenceObserved, bookingNo, ticketNo, train, "recoverer-scan"); err != nil {
		return err
	}
	return c.parkItem(ctx, dto, "Recovering")
}

// attemptRecord is the buyer's own record of the attempt. ok=false with a nil error is a CLEAN absence;
// an error is a failed read and must never be taken for "no token / no link".
func (c *Client) attemptRecord(ctx context.Context, dto lib.RecoverDto) (attempt.Record, bool, error) {
	if dto.AttemptId == "" || c.stateRedis == nil || c.stateRedis.Client == nil {
		return attempt.Record{}, false, nil
	}
	return attempt.Get(ctx, c.stateRedis.Client, dto.BookingId, dto.AttemptId)
}

// attemptToken is the attempt's grant token as the buyer persisted it ("" when absent or unreadable;
// only used where an error may safely read as absent)
func (c *Client) attemptToken(ctx context.Context, dto lib.RecoverDto) string {
	rec, ok, err := c.attemptRecord(ctx, dto)
	if err != nil || !ok {
		return ""
	}
	return rec.PayToken
}

// featureQueued reports whether the feature queue holds (queued, claimed or reclaimable)
// an item for this booking+attempt: the sweep defers to it. A failed check also defers.
func (c *Client) featureQueued(ctx context.Context, dto lib.RecoverDto) bool {
	q := c.featureQueue()
	if q == nil {
		return false
	}
	has, err := q.Has(ctx, dto.BookingId, dto.AttemptId)
	if err != nil {
		// not deferring is safe: the fenced rules only complete with evidence or park, and a strong
		// item that surfaces later records its numbers as late proof. It keeps ordinary rows moving.
		c.logger.Warn().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Could not check the feature queue, the sweep does not defer this booking")
		return false
	}
	return has
}

// enqueueFeature puts an item (back) on the leased feature queue
func (c *Client) enqueueFeature(ctx context.Context, dto lib.RecoverDto) error {
	q := c.featureQueue()
	if q == nil {
		return errors.New("no durable store for the feature recover queue")
	}
	dto.Feature = true
	enc, err := c.encr.EncryptAny(dto)
	if err != nil {
		return err
	}
	return q.Enqueue(ctx, dto.BookingId, dto.AttemptId, enc)
}

// DrainFeature works the leased feature queue: it reclaims dead workers' expired
// claims (dead-lettering, with an alert, the ones that spent their budget), then claims
// each queued item, processes it under a heartbeat and acknowledges it ONLY after zinc
// committed the outcome (a transition or attempt-evidence). It returns the booking ids
// it touched so the sweep leaves them alone this cycle.
func (c *Client) DrainFeature(ctx context.Context) (map[string]bool, error) {
	handled := map[string]bool{}
	c.flushPendingFeature(ctx)
	q := c.featureQueue()
	if q == nil {
		return handled, nil
	}
	budget := c.featureBudget()
	dead, err := q.Reclaim(ctx, time.Now(), budget, featureClaimBatch)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to reclaim expired feature claims")
	}
	for _, d := range dead {
		if c.isSuperseded(d.ID) {
			// its enriched copy lives elsewhere: no misleading alert, and the original leaves the dead letters
			if err := q.RemoveDead(ctx, d); err == nil {
				c.clearSuperseded(d.ID)
			}
			continue
		}
		c.alertDeadLetter(ctx, d, "its worker died too many times")
	}
	length, err := q.Len(ctx)
	if err != nil {
		return handled, err
	}
	for i := int64(0); i < length; i++ {
		it, err := q.Claim(ctx, time.Now(), c.featureLease())
		if err != nil {
			c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to claim a feature recover item")
			return handled, err
		}
		if it == nil {
			break
		}
		handled[it.BookingID] = true
		c.workFeatureItem(ctx, q, it, budget)
	}
	return handled, nil
}

func (c *Client) alertDeadLetter(ctx context.Context, it featureq.Item, why string) {
	c.logger.Error().Ctx(ctx).Str("alert", "feature_recover_dead_letter").Str("bookingId", it.BookingID).Str("attemptId", it.AttemptID).
		Msg("ALERT: a feature recover item spent its retry budget (" + why + ") and moved to the dead-letter list; a human must reconcile it")
}

// workFeatureItem processes one claimed item under a heartbeat, then acks or nacks it.
//
// The lease is held for the WHOLE pass, finalisation included: the heartbeat only stops when this
// function returns. Expiry is enforced locally too: if no heartbeat extended the lease in time
// (including on a Redis error) or another worker reclaimed it, the lease context is cancelled at
// once and no further zinc write happens for the item.
func (c *Client) workFeatureItem(ctx context.Context, q *featureq.Queue, it *featureq.Item, budget int) {
	if c.isSuperseded(it.ID) {
		// the enriched copy of this entry is already durably stored: acknowledge the numberless original
		if ok, err := q.Ack(ctx, it); err == nil && ok {
			c.clearSuperseded(it.ID)
			c.logger.Info().Ctx(ctx).Str("bookingId", it.BookingID).Msg("Dropped a superseded feature item (its enriched copy is stored)")
		}
		return
	}
	lease := c.featureLease()
	leaseCtx, cancelLease := context.WithCancel(ctx)
	defer cancelLease()
	var lost atomic.Bool
	lose := func(why string) {
		if lost.CompareAndSwap(false, true) {
			c.logger.Warn().Str("bookingId", it.BookingID).Str("why", why).Msg("Lost the lease of a feature recover item, stopping all work on it")
		}
		cancelLease()
	}
	// the local expiry: re-armed by every successful heartbeat
	expiry := time.AfterFunc(time.Until(it.Deadline), func() { lose("the lease expired before a heartbeat extended it") })
	defer expiry.Stop()

	var mu sync.Mutex // serialises heartbeat with payload updates (both address the entry by it.Member)
	hbDone := make(chan struct{})
	hbCtx, stop := context.WithCancel(ctx)
	go func() {
		defer close(hbDone)
		every := lease / 3
		if every <= 0 {
			every = time.Second
		}
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-t.C:
				mu.Lock()
				ok, err := q.Heartbeat(hbCtx, it, time.Now(), lease)
				deadline := it.Deadline
				mu.Unlock()
				switch {
				case err != nil:
					// not extended: the local expiry timer keeps running and will cut the work off
					c.logger.Warn().Err(err).Str("bookingId", it.BookingID).Msg("Feature item heartbeat failed")
				case !ok:
					lose("it was reclaimed by another worker")
					return
				default:
					// the persisted deadline, not "now + lease" measured after the reply
					expiry.Reset(time.Until(deadline))
				}
			}
		}
	}()
	defer func() { stop(); <-hbDone }()

	disc := &discovery{} // numbers discovered in THIS pass, from the moment a scan matched
	persist := func(pctx context.Context, d lib.RecoverDto) error {
		if c.failPersist {
			return errors.New("payload update failed (test)")
		}
		enc, err := c.encr.EncryptAny(d)
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		ok, err := q.UpdatePayload(pctx, it, enc)
		if err != nil {
			return err
		}
		if !ok {
			lose("the payload update found the lease gone")
			return errors.New("lease lost")
		}
		return nil
	}

	dto, derr := c.encr.DecryptAny(it.Payload)
	var resolved lib.RecoverDto
	var perr error
	if derr != nil {
		c.logger.Error().Ctx(ctx).Err(derr).Str("bookingId", it.BookingID).Msg("Failed to decrypt a feature recover item: retrying, then dead-lettering")
		perr = derr
	} else {
		c.logger.Info().Ctx(ctx).Str("bookingId", dto.BookingId).Int("attempts", it.Attempts).Msg("Processing feature recover item")
		resolved, perr = c.processItem(context.WithValue(withPersister(leaseCtx, persist), discoveryKey{}, disc), dto)
	}
	if lost.Load() {
		// its new owner finishes the item: no ack, no nack, no zinc write from here
		return
	}
	if perr == nil {
		if ok, err := q.Ack(ctx, it); err != nil || !ok {
			c.logger.Warn().Ctx(ctx).Err(err).Bool("owned", ok).Str("bookingId", it.BookingID).Msg("Feature item not acknowledged (the lease was lost): its new owner finishes it")
		}
		return
	}
	var wait *uncertainWaitError
	if errors.As(perr, &wait) {
		c.logger.Info().Ctx(ctx).Str("bookingId", it.BookingID).Msg("Feature item waits out the grace without spending an attempt")
		enrichedWait := ""
		if dd, set, _ := disc.get(); set {
			enrichedWait, _ = c.encr.EncryptAny(dd)
		}
		mu.Lock()
		_, _ = q.NackWith(ctx, it, false, budget, enrichedWait)
		mu.Unlock()
		return
	}
	var classify *classifyRetryError
	if errors.As(perr, &classify) {
		c.noteClassifyRetry(ctx, lib.RecoverDto{BookingId: it.BookingID, AttemptId: it.AttemptID})
		c.logger.Warn().Ctx(ctx).Err(perr).Str("bookingId", it.BookingID).Msg("Feature item needs a classification retry: no attempt spent")
		mu.Lock()
		_, _ = q.Nack(ctx, it, false, budget)
		mu.Unlock()
		return
	}
	c.logger.Error().Ctx(ctx).Err(perr).Str("bookingId", it.BookingID).Msg("Failed to process feature recover item")
	if it.Attempts+1 >= budget && derr == nil && dto.BookingNo == "" && dto.TicketNo == "" && resolved.BookingNo == "" && resolved.TicketNo == "" && !disc.has() {
		// (an item that carries ticket identifiers is never acknowledged on a park: zinc may hold no
		// evidence of them, so it goes to the dead-letter list WITH its encrypted payload instead)
		// last attempt: the robot's own safe end is parking the row for a human. It runs on the lease
		// context under the same heartbeat, so a lost lease cancels it.
		resolved.Attempts = it.Attempts + 1
		// ownership is re-proven right before the final zinc write (a heartbeat is a token-checked call)
		mu.Lock()
		own, herr := q.Heartbeat(ctx, it, time.Now(), lease)
		deadline := it.Deadline
		mu.Unlock()
		if herr != nil || !own {
			lose("ownership could not be proven before finalisation")
			return
		}
		expiry.Reset(time.Until(deadline))
		if c.parkExhausted(leaseCtx, resolved) && !lost.Load() {
			_, _ = q.Ack(ctx, it)
			return
		}
		if lost.Load() {
			return
		}
	}
	// numbers found in this pass travel INTO the Nack itself: the requeued entry or the dead letter is
	// written with the ENRICHED payload even when every earlier payload update failed
	enriched := ""
	if dd, set, _ := disc.get(); set {
		if enc, eerr := c.encr.EncryptAny(dd); eerr == nil {
			enriched = enc
		} else {
			c.logger.Error().Ctx(ctx).Err(eerr).Str("bookingId", it.BookingID).Str("alert", "feature_numbers_unstored").Msg("ALERT: discovered ticket numbers could not be encrypted into the feature item")
		}
	}
	if lost.Load() {
		return
	}
	mu.Lock()
	res, err := q.NackWith(ctx, it, true, budget, enriched)
	mu.Unlock()
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", it.BookingID).Msg("Failed to hand a feature item back")
		// what this pass proved must not die with the failed hand-back (a reclaim would dead-letter the
		// ORIGINAL, numberless entry): retry the token-checked update, then queue / outbox / memory
		if dd, set, _ := disc.get(); set {
			stored := false
			for i := 0; i < 3 && !stored && !lost.Load(); i++ {
				stored = persist(leaseCtx, dd) == nil
			}
			if !stored && !lost.Load() {
				dd.Feature = true
				if c.requeueFeatureDurably(ctx, dd) {
					// the enriched copy is stored: the numberless original is superseded (acked on its next sighting)
					c.markSuperseded(it.ID)
				}
			}
		}
		return
	}
	if res == featureq.NackDeadLettered {
		c.alertDeadLetter(ctx, *it, "it kept failing")
	}
}

type persistKey struct{}
type discoveryKey struct{}

// discovery is what a pass learned about the item's ticket numbers, kept IN MEMORY from the moment a
// scan matched, whatever happens next (a failed lookup, a failed payload update): the finaliser reads it,
// retries the store, and never acknowledges an item whose numbers are not durably recorded.
type discovery struct {
	mu     sync.Mutex
	dto    lib.RecoverDto
	set    bool
	stored bool
}

func (d *discovery) note(dto lib.RecoverDto, stored bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dto, d.set, d.stored = dto, true, stored
}

func (d *discovery) get() (lib.RecoverDto, bool, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dto, d.set, d.stored
}

func discoveryOf(ctx context.Context) *discovery {
	d, _ := ctx.Value(discoveryKey{}).(*discovery)
	return d
}

// noteDiscovered records a scan match in memory as an UNCLASSIFIED candidate (the grant token stays on
// the item) before anything can fail
func (c *Client) noteDiscovered(ctx context.Context, dto lib.RecoverDto, train, bookingNo, ticketNo string) {
	if d := discoveryOf(ctx); d != nil {
		dto.BookingNo, dto.TicketNo, dto.Time, dto.EvidenceKind = bookingNo, ticketNo, train, zinc.EvidenceCandidate
		if _, set, _ := d.get(); !set {
			d.note(dto, false)
		}
	}
}

// withPersister gives processing a way to durably store what it discovers about the item (ticket
// numbers found by a scan) in the claimed queue entry itself
func withPersister(ctx context.Context, fn func(context.Context, lib.RecoverDto) error) context.Context {
	return context.WithValue(ctx, persistKey{}, fn)
}

// persistDiscovered stores the numbers, train, grant token and evidence kind a scan found into the
// claimed item BEFORE the evidence write is attempted, so a failed write, a crash, a reclaim or the
// dead-letter list all still carry the only copy of the ticket identifiers. It returns the item
// updated. A failed store is logged, never fatal: the scan can find the ticket again.
func (c *Client) persistDiscovered(ctx context.Context, dto lib.RecoverDto, train, bookingNo, ticketNo, token, kind string) lib.RecoverDto {
	if dto.BookingNo == bookingNo && dto.TicketNo == ticketNo && dto.PayToken == token && dto.EvidenceKind == kind && dto.Time == train {
		return dto
	}
	dto.BookingNo, dto.TicketNo, dto.Time, dto.EvidenceKind = bookingNo, ticketNo, train, kind
	if kind == zinc.EvidenceObserved {
		// an observation is never proof: the grant token must not travel with it, or a retry could
		// promote it to verified evidence
		dto.PayToken = ""
	} else if token != "" {
		dto.PayToken = token
	}
	d := discoveryOf(ctx)
	if d != nil {
		d.note(dto, false) // in memory first
	}
	if fn, ok := ctx.Value(persistKey{}).(func(context.Context, lib.RecoverDto) error); ok && fn != nil {
		if err := fn(ctx, dto); err != nil {
			c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Could not store the discovered ticket numbers in the feature item")
		} else if d != nil {
			d.note(dto, true)
		}
	}
	return dto
}

// featureBookings are the bookings with a feature item queued or claimed (the expiry excludes them)
func (c *Client) featureBookings(ctx context.Context) ([]string, error) {
	q := c.featureQueue()
	if q == nil {
		return nil, nil
	}
	return q.Bookings(ctx)
}

func (d *discovery) has() bool {
	dto, set, _ := d.get()
	return set && (dto.BookingNo != "" || dto.TicketNo != "")
}

// processTracked is processItem that keeps what a scan discovered even when the pass fails: the item a
// caller requeues carries the numbers, not the pre-scan one (sweep and plain drain have no queue entry
// to update in place)
func (c *Client) processTracked(ctx context.Context, dto lib.RecoverDto) (lib.RecoverDto, error) {
	disc := &discovery{}
	resolved, err := c.processItem(context.WithValue(ctx, discoveryKey{}, disc), dto)
	if err != nil && disc.has() {
		dd, _, _ := disc.get()
		resolved.BookingNo, resolved.TicketNo, resolved.Time, resolved.EvidenceKind, resolved.PayToken = dd.BookingNo, dd.TicketNo, dd.Time, dd.EvidenceKind, dd.PayToken
		resolved.Feature = true
	}
	return resolved, err
}

// verifiableKind: the item's numbers may still be written as verified evidence (they came from the
// buyer's own post-Complete write, or were classified verified); observed and unclassified ones may not
func verifiableKind(dto lib.RecoverDto) bool {
	return dto.EvidenceKind == "" || dto.EvidenceKind == zinc.EvidenceVerified
}

// classifyRetryError: a pass that could not classify the row (no zinc, no attempt record) and must try
// again WITHOUT spending an attempt: the item keeps its identifiers and is never parked-and-dropped
type classifyRetryError struct{ cause error }

func (e *classifyRetryError) Error() string {
	return "classification needs a retry: " + e.cause.Error()
}
func (e *classifyRetryError) Unwrap() error { return e.cause }
