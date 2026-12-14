package buyer

import (
	"context"
	"encoding/json"
	"fmt"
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

func (c *Client) recordOffer(ctx context.Context, result string) {
	if m, err := otel.Meter(c.psm).Int64Counter("buyer_card_offer_total"); err == nil {
		m.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	}
}

func (c *Client) recordOffersPerSeat(ctx context.Context, n int) {
	if h, err := otel.Meter(c.psm).Int64Histogram("buyer_card_offers_per_seat"); err == nil {
		h.Record(ctx, int64(n))
	}
}

// releaseHeld frees the held KTMB seat (best effort for the caller to report)
func (c *Client) releaseHeld(ctx context.Context, userData, bookingData string) error {
	if c.releaseFn != nil {
		return c.releaseFn(ctx, userData, bookingData)
	}
	_, err := c.buyer.Release(ctx, userData, bookingData)
	return err
}

func (c *Client) releaseAndLog(ctx context.Context, userData, bookingData, why string) error {
	c.logger.Info().Ctx(ctx).Str("why", why).Msg("Releasing held seat")
	if e := c.releaseHeld(ctx, userData, bookingData); e != nil {
		c.logger.Error().Ctx(ctx).Err(e).Msg("Failed to release")
		return e
	}
	return nil
}

// getReserve asks zinc for the next pending booking of the slot; found=false on 404
func (c *Client) getReserve(ctx context.Context, direction, date, t string) (data zinc.BookingPrincipalRes, found bool, err error) {
	resp, err := c.zinc.GetApiVVersionBookingReserveDirectionDateTime(ctx, "1.0", direction, date, t)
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
	if er := json.Unmarshal(content, &data); er != nil {
		c.logger.Error().Err(er).Str("content", string(content)).Msg("Failed to decode response from CDC endpoint")
		return data, false, er
	}
	return data, true, nil
}

// postBuying marks the booking Buying. For a card booking zinc authorises the
// card here: 402 card_declined, 409 card_auth_unknown / stale.
func (c *Client) postBuying(ctx context.Context, id openapi_types.UUID) (status int, body string, err error) {
	resp, err := c.zinc.PostApiVVersionBookingBuyingId(ctx, "1.0", id)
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

// offerSeat finds the booking the held seat is bought for. It reserves the
// next pending booking of the slot and marks it Buying; when a card booking is
// declined (402) or its authorisation is unknown/stale (409) zinc stops
// returning that booking, so the next GET reserve yields the NEXT booking in
// the queue and the same seat is offered to it. The seat is released when:
// nobody is waiting (404), the offers or time budget for the seat are spent,
// the seat is too old to risk another card authorisation, zinc offers a
// booking the seat already failed for, or buying answers any other non-200.
//
// ok=true means data is in Buying and the buyer owns the seat; ok=false means
// the seat was released (err is only set when releasing failed or zinc was
// unreachable).
func (c *Client) offerSeat(ctx context.Context, popTime time.Time, reservedAt, direction, date, t, userData, bookingData string) (data zinc.BookingPrincipalRes, ok bool, err error) {
	deadline := popTime.Add(c.offerBudget())
	offered := map[openapi_types.UUID]bool{}
	for offer := 0; ; offer++ {
		data, found, e := c.getReserve(ctx, direction, date, t)
		if e != nil {
			return data, false, e
		}
		if !found {
			c.logger.Info().Msg("No booking found, releasing reservation...")
			c.recordOffersPerSeat(ctx, offer)
			return data, false, c.releaseAndLog(ctx, userData, bookingData, "no booking")
		}
		if offered[data.Id] {
			// the seat already failed for this booking; never re-offer it
			c.logger.Warn().Ctx(ctx).Str("bookingId", data.Id.String()).Msg("zinc offered a booking this seat already failed for, releasing")
			c.recordOffer(ctx, "repeat")
			c.recordOffersPerSeat(ctx, offer)
			return data, false, c.releaseAndLog(ctx, userData, bookingData, "repeat booking")
		}
		offered[data.Id] = true

		status, body, e := c.postBuying(ctx, data.Id)
		if e != nil {
			return data, false, e
		}
		switch status {
		case http.StatusOK:
			c.recordOffer(ctx, "ok")
			c.recordOffersPerSeat(ctx, offer+1)
			return data, true, nil
		case http.StatusPaymentRequired, http.StatusConflict:
			result := "declined"
			if status == http.StatusConflict {
				result = "unknown"
			}
			c.recordOffer(ctx, result)
			c.logger.Warn().Ctx(ctx).Int("status", status).Str("bookingId", data.Id.String()).Str("body", truncate(body, 300)).Int("offer", offer+1).Msg("Card booking could not take the seat, offering it to the next booking")
			if offer+1 >= c.maxOffers() {
				c.recordOffersPerSeat(ctx, offer+1)
				return data, false, c.releaseAndLog(ctx, userData, bookingData, "offers exhausted")
			}
			if !c.now().Before(deadline) {
				c.recordOffersPerSeat(ctx, offer+1)
				return data, false, c.releaseAndLog(ctx, userData, bookingData, "offer budget spent")
			}
			if age, has := seatAge(reservedAt, c.now()); has && age > c.maxSeatAge() {
				c.recordOffersPerSeat(ctx, offer+1)
				return data, false, c.releaseAndLog(ctx, userData, bookingData, "seat too old for another card authorisation")
			}
			continue
		default:
			c.recordOffer(ctx, "error")
			c.recordOffersPerSeat(ctx, offer+1)
			rErr := fmt.Errorf("failed to mark booking as buying: status %d", status)
			c.logger.Error().Err(rErr).Str("body", truncate(body, 300)).Msg("failed to get mark booking as buying, releasing the seat")
			// the item is already popped: without a release the seat idles until KTMB expires it
			if relErr := c.releaseAndLog(ctx, userData, bookingData, "buying refused"); relErr != nil {
				return data, false, relErr
			}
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
