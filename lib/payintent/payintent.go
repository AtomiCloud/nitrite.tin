// Package payintent is the durable write-ahead record of "KTMB Pay is about to
// run for this booking". Redis can close during a hard SIGTERM drain, or the
// process can die, between KTMB moving money and the buyer parking the booking
// for recovery; without a record written BEFORE Pay, that booking would sit in
// Buying with no recover item and no trace.
//
// Two pieces, both written before Pay:
//   - an outbox entry in a sorted set (score = lease expiry, member = the
//     encrypted recover record, already flagged uncertain). A buyer that finishes
//     removes it; one that does not leaves it, and any buyer's drain loop promotes
//     it to the recover queue once the lease has passed.
//   - a per-booking key holding when the Pay began. A recovery item rebuilt from
//     zinc (sweep) reads it to know the outcome is uncertain and since when, for
//     wallet bookings as well as card ones.
package payintent

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix = "paying:"
	keyTTL    = 30 * 24 * time.Hour
	// DefaultQueue is the sorted set holding unfinished pay intents
	DefaultQueue = "buyer-paying"
)

func key(bookingId string) string { return keyPrefix + bookingId }

// Begin records the intent: the outbox member (due at at+lease) and the marker
// of when this Pay began (overwritten per Pay: only one is ever live per booking)
func Begin(ctx context.Context, r redis.Cmdable, queue, member, bookingId string, at time.Time, lease time.Duration) error {
	pipe := r.TxPipeline()
	pipe.ZAdd(ctx, queue, redis.Z{Score: float64(at.Add(lease).Unix()), Member: member})
	pipe.Set(ctx, key(bookingId), at.UTC().Format(time.RFC3339), keyTTL)
	_, err := pipe.Exec(ctx)
	return err
}

// Done removes the outbox member once the outcome is durably handled elsewhere
// (the booking completed, or the recover record is queued). The per-booking
// marker stays: it still says the outcome may have been uncertain.
func Done(ctx context.Context, r redis.Cmdable, queue, member string) error {
	if member == "" {
		return nil
	}
	return r.ZRem(ctx, queue, member).Err()
}

// Clean removes the member and the marker: Pay provably moved no money
// (KTMB refused it with a known, revertable answer)
func Clean(ctx context.Context, r redis.Cmdable, queue, member, bookingId string) error {
	pipe := r.TxPipeline()
	if member != "" {
		pipe.ZRem(ctx, queue, member)
	}
	pipe.Del(ctx, key(bookingId))
	_, err := pipe.Exec(ctx)
	return err
}

// At returns when the booking's last Pay began, if a marker exists
func At(ctx context.Context, r redis.Cmdable, bookingId string) (time.Time, bool, error) {
	raw, err := r.Get(ctx, key(bookingId)).Result()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false, nil
	}
	return t, true, nil
}

// SetIfAbsent records the first moment the booking was seen uncertain when no
// marker exists (a zinc-reported uncertainty), and returns the stored moment, so
// the grace window runs from the first sighting instead of restarting at every pass
func SetIfAbsent(ctx context.Context, r redis.Cmdable, bookingId string, at time.Time) (time.Time, error) {
	if err := r.SetNX(ctx, key(bookingId), at.UTC().Format(time.RFC3339), keyTTL).Err(); err != nil {
		return time.Time{}, err
	}
	t, ok, err := At(ctx, r, bookingId)
	if err != nil {
		return time.Time{}, err
	}
	if !ok {
		return at, nil
	}
	return t, nil
}

// claimScript takes a due member by moving its score out by the lease, only if
// nobody else did first (so concurrent workers never both promote it)
var claimScript = redis.NewScript(`
local s = redis.call('ZSCORE', KEYS[1], ARGV[1])
if s and tonumber(s) <= tonumber(ARGV[2]) then
  redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
  return 1
end
return 0`)

// Due lists up to n members whose lease has passed
func Due(ctx context.Context, r redis.Cmdable, queue string, now time.Time, n int64) ([]string, error) {
	return r.ZRangeByScore(ctx, queue, &redis.ZRangeBy{Min: "-inf", Max: strconv.FormatInt(now.Unix(), 10), Count: n}).Result()
}

// Claim leases a due member to the caller for lease
func Claim(ctx context.Context, r redis.Cmdable, queue, member string, now time.Time, lease time.Duration) (bool, error) {
	got, err := claimScript.Run(ctx, r, []string{queue}, member, now.Unix(), now.Add(lease).Unix()).Int()
	return got == 1, err
}
