// Package attempt durably records which card payment attempt zinc bound to a
// booking at Buying, so recovery never has to guess it after a lost queue item.
//
// One Redis hash per booking: field "current" is the latest attempt id; one
// field per attempt id holds a JSON Record. Records carry the stable KTMB hold
// id (SHA-256 of the hold's bookingData; never the raw KTMB tokens) and, once
// KTMB has confirmed the purchase, the KTMB booking number. That booking
// number is the evidence linking a ticket on our KTMB account to the attempt.
package attempt

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix = "attempt:"
	current   = "current"
	ttl       = 30 * 24 * time.Hour
)

// Record is what is known about one payment attempt
type Record struct {
	AttemptId string `json:"attemptId"`
	// HoldId is the stable id of the KTMB hold the attempt was bought on
	HoldId string `json:"holdId"`
	// KtmbBookingNo is set once KTMB confirmed the purchase for this attempt
	KtmbBookingNo string    `json:"ktmbBookingNo,omitempty"`
	At            time.Time `json:"at"`
	// Uncertain/UncertainAt: a Pay/Complete whose outcome is unknown; kept here
	// so a recovery item rebuilt from zinc still holds off recycling
	Uncertain   bool      `json:"uncertain,omitempty"`
	UncertainAt time.Time `json:"uncertainAt,omitempty"`
	// NoPay is the buyer's explicit, positive record that this attempt ended BEFORE
	// KTMB Pay was reached (or that KTMB refused Pay with money unmoved). Without it,
	// the absence of a pay marker proves nothing: it may have been lost with the Pay.
	NoPay bool `json:"noPay,omitempty"`
	// PayToken is the pay-grant token of a feature row's attempt (written before the
	// pay fence is asked for): the recoverer counts the KTMB booking-number link as
	// attempt-bound evidence only together with it. Empty for ordinary rows.
	PayToken string `json:"payToken,omitempty"`
}

func key(bookingId string) string { return keyPrefix + bookingId }

// Save records a new attempt (and makes it current) when zinc answers Buying
func Save(ctx context.Context, r redis.Cmdable, bookingId, attemptId, holdId string, now time.Time) error {
	b, err := json.Marshal(Record{AttemptId: attemptId, HoldId: holdId, At: now.UTC()})
	if err != nil {
		return err
	}
	// the record is always written; the current pointer moves only forward in time: a delayed Save of an
	// OLDER attempt (a stalled buyer) can never overwrite the pointer a newer attempt already set
	return saveScript.Run(ctx, r, []string{key(bookingId)}, attemptId, string(b), now.UTC().UnixNano(), int64(ttl/time.Second)).Err()
}

var saveScript = redis.NewScript(`
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
local at = tonumber(redis.call('HGET', KEYS[1], 'currentAt'))
if at == nil or at <= tonumber(ARGV[3]) then
  redis.call('HSET', KEYS[1], 'current', ARGV[1])
  redis.call('HSET', KEYS[1], 'currentAt', ARGV[3])
end
redis.call('EXPIRE', KEYS[1], ARGV[4])
return 1`)

// Get returns the record of attemptId (the current attempt when attemptId is empty)
func Get(ctx context.Context, r redis.Cmdable, bookingId, attemptId string) (Record, bool, error) {
	if attemptId == "" {
		cur, err := r.HGet(ctx, key(bookingId), current).Result()
		if err == redis.Nil {
			return Record{}, false, nil
		}
		if err != nil {
			return Record{}, false, err
		}
		attemptId = cur
	}
	raw, err := r.HGet(ctx, key(bookingId), attemptId).Result()
	if err == redis.Nil {
		return Record{AttemptId: attemptId}, false, nil
	}
	if err != nil {
		return Record{}, false, err
	}
	var rec Record
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return Record{}, false, err
	}
	return rec, true, nil
}

// MarkBooked records the KTMB booking number confirmed for the attempt
func MarkBooked(ctx context.Context, r redis.Cmdable, bookingId, attemptId, ktmbBookingNo string) error {
	rec, ok, err := Get(ctx, r, bookingId, attemptId)
	if err != nil {
		return err
	}
	if !ok {
		rec = Record{AttemptId: attemptId, At: time.Now().UTC()}
	}
	rec.KtmbBookingNo = ktmbBookingNo
	return write(ctx, r, bookingId, attemptId, rec)
}

// MarkNoPay records that the attempt provably never paid
func MarkNoPay(ctx context.Context, r redis.Cmdable, bookingId, attemptId string) error {
	rec, ok, err := Get(ctx, r, bookingId, attemptId)
	if err != nil {
		return err
	}
	if !ok {
		rec = Record{AttemptId: attemptId, At: time.Now().UTC()}
	}
	rec.NoPay = true
	return write(ctx, r, bookingId, attemptId, rec)
}

// MarkUncertain flags the attempt's Pay/Complete outcome as unknown
func MarkUncertain(ctx context.Context, r redis.Cmdable, bookingId, attemptId string, at time.Time) error {
	rec, ok, err := Get(ctx, r, bookingId, attemptId)
	if err != nil {
		return err
	}
	if !ok {
		rec = Record{AttemptId: attemptId, At: at.UTC()}
	}
	rec.Uncertain = true
	rec.UncertainAt = at.UTC()
	return write(ctx, r, bookingId, attemptId, rec)
}

// write stores the record and restores the current pointer when it is absent
func write(ctx context.Context, r redis.Cmdable, bookingId, attemptId string, rec Record) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	pipe := r.TxPipeline()
	pipe.HSet(ctx, key(bookingId), attemptId, string(b))
	pipe.HSetNX(ctx, key(bookingId), current, attemptId)
	pipe.Expire(ctx, key(bookingId), ttl)
	_, err = pipe.Exec(ctx)
	return err
}

// MarkPayToken records the pay-grant token of a feature row's attempt (multi-slot
// booking pay fence): written before the grant is asked for, so a recoverer that
// finds a ticket linked to the attempt knows the buyer held the grant
func MarkPayToken(ctx context.Context, r redis.Cmdable, bookingId, attemptId, payToken string) error {
	rec, ok, err := Get(ctx, r, bookingId, attemptId)
	if err != nil {
		return err
	}
	if !ok {
		rec = Record{AttemptId: attemptId, At: time.Now().UTC()}
	}
	rec.PayToken = payToken
	return write(ctx, r, bookingId, attemptId, rec)
}
