package buyer

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"io"
	"net/http"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// defaults apply when the matching BuyerConfig field is unset (<= 0)
const (
	defaultMaxCardOffersPerSeat = 3
	defaultCardOfferBudget      = 30 * time.Second
	defaultMaxSeatAgeForCard    = 120 * time.Second
	defaultZincCallTimeout      = 15 * time.Second
)

// the only zinc buying refusals that hand the seat to the next booking
// (CARD-V1 §2.5): 402 card_declined, 409 card_auth_unknown, 409 stale
const (
	codeCardDeclined    = "card_declined"
	codeCardAuthUnknown = "card_auth_unknown"
	codeStale           = "stale"
)

func (c *Client) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *Client) maxOffers() int {
	if c.buyerCfg.MaxCardOffersPerSeat > 0 {
		return c.buyerCfg.MaxCardOffersPerSeat
	}
	return defaultMaxCardOffersPerSeat
}

func (c *Client) offerBudget() time.Duration {
	if c.buyerCfg.CardOfferBudgetSeconds > 0 {
		return time.Duration(c.buyerCfg.CardOfferBudgetSeconds) * time.Second
	}
	return defaultCardOfferBudget
}

func (c *Client) maxSeatAge() time.Duration {
	if c.buyerCfg.MaxSeatAgeForCardSeconds > 0 {
		return time.Duration(c.buyerCfg.MaxSeatAgeForCardSeconds) * time.Second
	}
	return defaultMaxSeatAgeForCard
}

func (c *Client) zincCallTimeout() time.Duration {
	if c.buyerCfg.ZincCallTimeoutSeconds > 0 {
		return time.Duration(c.buyerCfg.ZincCallTimeoutSeconds) * time.Second
	}
	return defaultZincCallTimeout
}

// seatAge is how long ago the seat was reserved; ok=false when the queue item
// carries no (parsable) reservedAt, e.g. an item queued before this field existed
func seatAge(reservedAt string, now time.Time) (time.Duration, bool) {
	if reservedAt == "" {
		return 0, false
	}
	at, err := time.Parse(time.RFC3339, reservedAt)
	if err != nil {
		return 0, false
	}
	return now.Sub(at), true
}

// logSeatAge records how old the seat is when the buyer pops it, to measure
// the KTMB hold length from real runs
func (c *Client) logSeatAge(ctx context.Context, reservedAt string, now time.Time, direction, date, t string) {
	age, ok := seatAge(reservedAt, now)
	if !ok {
		return
	}
	c.logger.Info().Ctx(ctx).Dur("seatAge", age).Float64("seatAgeSeconds", age.Seconds()).Str("reservedAt", reservedAt).
		Str("date", date).Str("time", t).Str("dir", direction).Msg("Seat age at pop")
	if h, err := otel.Meter(c.psm).Float64Histogram("buyer_seat_age_seconds"); err == nil {
		h.Record(ctx, age.Seconds())
	}
}

func (c *Client) recordCounter(ctx context.Context, name, result string) {
	if m, err := otel.Meter(c.psm).Int64Counter(name); err == nil {
		m.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	}
}

func (c *Client) recordOffer(ctx context.Context, result string) {
	c.recordCounter(ctx, "buyer_card_offer_total", result)
}

func (c *Client) recordOffersPerSeat(ctx context.Context, n int) {
	if h, err := otel.Meter(c.psm).Int64Histogram("buyer_card_offers_per_seat"); err == nil {
		h.Record(ctx, int64(n))
	}
}

// maxExcludeIds is zinc's cap on repeated exclude params
const maxExcludeIds = 20

// excludeIds adds every booking id already offered this seat to GET reserve as
// repeated exclude=<id> params (zinc returns the next pickable booking not in
// the list, or 404)
func excludeIds(ids []string) zinc.RequestEditorFn {
	if len(ids) > maxExcludeIds {
		ids = ids[len(ids)-maxExcludeIds:]
	}
	return func(_ context.Context, req *http.Request) error {
		q := req.URL.Query()
		for _, id := range ids {
			q.Add("exclude", id)
		}
		req.URL.RawQuery = q.Encode()
		return nil
	}
}

// getReserve asks zinc for the next pending booking of the slot; found=false on 404
func (c *Client) getReserve(ctx context.Context, direction, date, t string, offered []string, slotAware bool) (data zinc.BookingPrincipalRes, found bool, err error) {
	var editors []zinc.RequestEditorFn
	if slotAware {
		// slot-aware mode only: zinc then also offers multi-slot / party bookings
		editors = append(editors, zinc.WithSlotAware())
	}
	if c.buyerCfg.PassOfferedIds && len(offered) > 0 {
		editors = append(editors, excludeIds(offered))
	}
	resp, err := c.zinc.GetApiVVersionBookingReserveDirectionDateTime(ctx, "1.0", direction, date, t, editors...)
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to get reserved datetime")
		return data, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return data, false, nil
	}
	content, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		c.logger.Error().Err(readErr).Msg("Failed to read response from http response from booking reserve get endpoint")
		return data, false, readErr
	}
	if resp.StatusCode != http.StatusOK {
		return data, false, fmt.Errorf("reserve lookup answered status %d", resp.StatusCode)
	}
	if er := json.Unmarshal(content, &data); er != nil {
		c.logger.Error().Err(er).Int("bytes", len(content)).Msg("Failed to decode response from CDC endpoint")
		return data, false, er
	}
	return data, true, nil
}

// problemCode extracts data.code from a zinc Problem Details body
func problemCode(body string) string {
	var p struct {
		Data struct {
			Code string `json:"code"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		return ""
	}
	return p.Data.Code
}

// handoffResult classifies a buying answer for an ORDINARY row: only the three
// exact status+code pairs hand the seat on; everything else is "other"
func handoffResult(status int, body string) (string, bool) {
	return handoffResultFor(status, body, false)
}

// handoffResultFor is handoffResult; for a feature row (multi-slot / party booking)
// five more 409 codes hand the seat on, because nothing moved at zinc and the seat
// can still serve the next booking (plan §5). An ordinary row keeps today's generic
// refusal for them: tin releases the seat.
func handoffResultFor(status int, body string, feature bool) (string, bool) {
	code := problemCode(body)
	if feature && status == http.StatusConflict {
		switch code {
		case zinc.CodeBookingNotPending:
			return "not_pending", true
		case zinc.CodeSlotNotAcceptable:
			return "slot_not_acceptable", true
		case zinc.CodePartyPinned:
			return "party_pinned", true
		case zinc.CodeSlotRequired:
			return "slot_required", true
		case zinc.CodePassengerBusy:
			return "passenger_busy", true
		}
	}
	switch {
	case status == http.StatusPaymentRequired && code == codeCardDeclined:
		return "declined", true
	case status == http.StatusConflict && code == codeCardAuthUnknown:
		return "unknown", true
	case status == http.StatusConflict && code == codeStale:
		return "stale", true
	}
	return "other", false
}

// attemptIdOf reads paymentAttemptId from a 200 buying body (nil for wallet bookings)
func attemptIdOf(body string) *openapi_types.UUID {
	var r struct {
		PaymentAttemptId *string `json:"paymentAttemptId"`
	}
	if err := json.Unmarshal([]byte(body), &r); err != nil || r.PaymentAttemptId == nil || *r.PaymentAttemptId == "" {
		return nil
	}
	var id openapi_types.UUID
	if err := id.UnmarshalText([]byte(*r.PaymentAttemptId)); err != nil {
		return nil
	}
	return &id
}

// postBuying marks the booking Buying. For a card booking zinc authorises the
// card here: 402 card_declined, 409 card_auth_unknown / stale.
func (c *Client) postBuying(ctx context.Context, id openapi_types.UUID, holdTime string) (status int, body string, err error) {
	// holdTime is non-empty for a feature row only: its buying names the train (ordinary
	// rows send today's call, unchanged)
	resp, err := c.zinc.PostApiVVersionBookingBuyingId(ctx, "1.0", id, zinc.WithTime(holdTime))
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to get buying id")
		return 0, "", err
	}
	defer resp.Body.Close()
	b, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		c.logger.Error().Err(readErr).Msg("Failed to read response from http response from booking buying endpoint")
		return resp.StatusCode, "", readErr
	}
	return resp.StatusCode, string(b), nil
}

// callCtx bounds one zinc call: the per-call timeout and, for a re-offer, the
// time left in the seat's budget (so no call can outlive the budget)
func (c *Client) callCtx(ctx context.Context, deadline time.Time, reoffer bool) (context.Context, context.CancelFunc) {
	d := c.zincCallTimeout()
	if reoffer {
		if left := deadline.Sub(c.now()); left < d {
			d = left
		}
	}
	if d <= 0 {
		d = time.Millisecond
	}
	return context.WithTimeout(ctx, d)
}

// reofferBlocked says why the seat may no longer be offered to another
// booking: budget spent or too old for another card authorisation. It is
// checked right before every re-offer (the lookup AND the buying call).
func (c *Client) reofferBlocked(reservedAt string, deadline time.Time) string {
	now := c.now()
	if !now.Before(deadline) {
		return "offer budget spent"
	}
	if age, has := seatAge(reservedAt, now); has && age > c.maxSeatAge() {
		return "seat too old for another card authorisation"
	}
	return ""
}

// offerSeat finds the booking the held seat is bought for. It reserves the
// next pending booking of the slot and marks it Buying; when a card booking is
// declined (402 card_declined) or its authorisation is unknown/stale (409
// card_auth_unknown / stale) the same seat is offered to the NEXT booking.
// Every zinc call has a deadline, and the budget and seat age are re-checked
// immediately before each re-offer.
//
// Seat ownership: ok=true means the booking is in Buying and the buyer owns
// the seat. ok=false means the seat was released through cleanupSeat (the one
// pre-purchase cleanup, durable when KTMB cannot confirm in time) on EVERY
// path, including zinc errors and cancellation.
func (c *Client) offerSeat(ctx context.Context, popTime time.Time, reservedAt, direction, date, t, userData, bookingData string) (data zinc.BookingPrincipalRes, ok bool, err error) {
	tokens := ktmbTokens{UserData: userData, BookingData: bookingData}
	release := func(why string) { c.cleanupSeat(ctx, why, tokens, tokens) }
	// the mode is read once per seat: a flip mid-offer never changes how this seat is handled
	slotAware := c.slotAwareOn(ctx)
	deadline := popTime.Add(c.offerBudget())
	offered := []string{}
	seen := map[openapi_types.UUID]bool{}
	for offer := 0; ; offer++ {
		reoffer := offer > 0
		if reoffer {
			if why := c.reofferBlocked(reservedAt, deadline); why != "" {
				c.recordOffersPerSeat(ctx, offer)
				release(why)
				return data, false, nil
			}
		}
		gctx, gcancel := c.callCtx(ctx, deadline, reoffer)
		data, found, e := c.getReserve(gctx, direction, date, t, offered, slotAware)
		gcancel()
		if e != nil {
			release("reserve lookup failed")
			return data, false, e
		}
		if !found {
			c.logger.Info().Msg("No booking found, releasing reservation...")
			c.recordOffersPerSeat(ctx, offer)
			release("no booking")
			return data, false, nil
		}
		if seen[data.Id] {
			// the seat already failed for this booking; never re-offer it
			c.logger.Warn().Ctx(ctx).Str("bookingId", data.Id.String()).Msg("zinc offered a booking this seat already failed for, releasing")
			c.recordOffer(ctx, "repeat")
			c.recordOffersPerSeat(ctx, offer)
			release("repeat booking")
			return data, false, nil
		}
		seen[data.Id] = true
		offered = append(offered, data.Id.String())
		feature := zinc.IsFeatureRow(data)
		if feature && !slotAware {
			// fail closed: without slot-aware mode (flag off, or zinc does not report multiSlot
			// AND payFence) a multi-slot / party booking is never bought, whatever zinc returned
			c.logger.Warn().Ctx(ctx).Str("bookingId", data.Id.String()).Msg("zinc offered a multi-slot / party booking but slot-aware mode is off, releasing the seat")
			c.recordOffer(ctx, "feature_blocked")
			c.recordOffersPerSeat(ctx, offer)
			release("feature booking while slot-aware mode is off")
			return data, false, nil
		}

		if feature && !acceptsTime(acceptedOf(data), t) {
			// the accepted-time guard: never claim a booking that does not accept this train. The
			// mismatch is logged and the seat is handed on (nothing moved at zinc yet).
			c.logger.Warn().Ctx(ctx).Str("bookingId", data.Id.String()).Str("time", t).Msg("Multi-slot booking does not list this train in acceptedTimes, handing the seat on")
			c.recordOffer(ctx, "slot_mismatch")
			if offer+1 >= c.maxOffers() {
				c.recordOffersPerSeat(ctx, offer+1)
				release("offers exhausted")
				return data, false, nil
			}
			continue
		}

		// the lookup may have been slow: re-check right before the authorisation
		if reoffer {
			if why := c.reofferBlocked(reservedAt, deadline); why != "" {
				c.recordOffersPerSeat(ctx, offer)
				release(why)
				return data, false, nil
			}
		}
		bctx, bcancel := c.callCtx(ctx, deadline, reoffer)
		buyTime := ""
		if feature {
			buyTime = t // a feature row's buying names the train of this hold
		}
		status, body, e := c.postBuying(bctx, data.Id, buyTime)
		bcancel()
		if e != nil {
			c.recordOffer(ctx, "error")
			release("buying call failed")
			return data, false, e
		}
		if status == http.StatusOK {
			data.PaymentAttemptId = attemptIdOf(body)
			c.recordOffer(ctx, "ok")
			c.recordOffersPerSeat(ctx, offer+1)
			return data, true, nil
		}
		result, handoff := handoffResultFor(status, body, feature)
		c.recordOffer(ctx, result)
		if !handoff {
			c.recordOffersPerSeat(ctx, offer+1)
			rErr := fmt.Errorf("failed to mark booking as buying: status %d", status)
			c.logger.Error().Err(rErr).Str("body", safelog.Text(body)).Msg("failed to get mark booking as buying, releasing the seat")
			// the item is already popped: without a release the seat idles until KTMB expires it
			release("buying refused")
			return data, false, nil
		}
		c.logger.Warn().Ctx(ctx).Int("status", status).Str("result", result).Str("bookingId", data.Id.String()).Int("offer", offer+1).Msg("Card booking could not take the seat, offering it to the next booking")
		if offer+1 >= c.maxOffers() {
			c.recordOffersPerSeat(ctx, offer+1)
			release("offers exhausted")
			return data, false, nil
		}
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
