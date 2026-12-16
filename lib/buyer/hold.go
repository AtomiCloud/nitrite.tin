package buyer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	holdKeyPrefix = "buyer:hold:"
	// holdClaimTTL outlives any KTMB hold, so a duplicate delivery is rejected
	// for as long as the seat could still exist
	holdClaimTTL = 24 * time.Hour
	holdClaimed  = "claimed"
	holdDone     = "done"

	// claim lookups retry briefly before giving up; giving up NEVER cancels the seat
	claimAttempts = 3
	claimRetryGap = 150 * time.Millisecond

	// cleanupWriteTimeout bounds the write-ahead record (the first thing a
	// cleanup does, so it lands before a SIGTERM drain closes Redis);
	// cleanupReleaseTimeout bounds the KTMB cancel; the two fit the 5 s drain.
	cleanupWriteTimeout   = 1 * time.Second
	cleanupReleaseTimeout = 3 * time.Second
	// parkTimeout bounds the recovery parking steps that must outlive SIGTERM
	parkTimeout = 30 * time.Second

	defaultPendingReleaseQueue = "buyer-pending-release"
	maxPendingReleaseAttempts  = 20
	pendingDrainInterval       = 30 * time.Second
	// pendingLease hides a record from the drain while its owner works on it
	// (visibility timeout); a crashed owner's record is retried after it
	pendingLease = 60 * time.Second
	pendingBatch = 20
)

// holdID is a stable id for a KTMB hold. BookingData identifies the reservation
// and does not change between the reserver pushing it and a duplicate LPUSH.
func holdID(bookingData string) string {
	sum := sha256.Sum256([]byte(bookingData))
	return hex.EncodeToString(sum[:16])
}

// detached returns a context that survives cancellation (SIGTERM drain) but is
// bounded by d
func detached(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), d)
}

// holdGuardLease is how long the write-ahead guard record of a hold in
// progress stays hidden from the drain. It outlasts every pre-payment step (the
// offer budget, BookStart, SetPassenger), and the guard is removed before Pay
// starts, so a live purchase is never cancelled from under it; a buyer that dies
// or is cut off by a hard drain leaves it behind and the drain releases the seat.
const holdGuardLease = 2 * time.Minute

type guardKey struct{}

// seatGuard is the durable write-ahead record of one hold the buyer is working
// on: written the moment the hold is claimed, BEFORE any zinc or KTMB call, so
// a drain that closes Redis while a zinc call is still stuck cannot lose the seat
type seatGuard struct {
	mu     sync.Mutex
	member string
	owner  string // this buyer's ownership token for the guard
}

// guardHeartbeat is how often a live buyer pushes its guard's due time out, so a
// guard only falls due when its buyer died or was cut off.
var guardHeartbeat = 30 * time.Second

// ownersKey is the hash of explicit, POSITIVE ownership: member -> the token of
// the buyer that wrote the guard. The buyer may refresh or drop its guard (and so
// proceed to Pay) only while its own token is still there; a drain's claim removes
// it in the same script that claims the record. Ownership is therefore a fact that
// has to be present, never inferred from a clock, a score or the absence of a claim
// entry: if the token, the member or the whole hash is gone for any reason, Pay is
// NOT allowed.
func (c *Client) ownersKey() string { return c.pendingQueue() + ":owners" }

// guardLiveScript runs ARGV[3] ("refresh" or "drop") on a guard member only while
// the caller's owner token (ARGV[2]) is still the recorded owner and the member
// exists. Returns 1 when it acted.
var guardLiveScript = redis.NewScript(`
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
  return 0
end
local s = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not s then
  return 0
end
if ARGV[3] == 'refresh' then
  redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
else
  redis.call('ZREM', KEYS[1], ARGV[1])
  redis.call('HDEL', KEYS[2], ARGV[1])
end
return 1`)

// guardSeat writes the guard record for the claimed hold and returns a context
// carrying it, plus a stop func that ends its heartbeat. While the buy runs, a
// heartbeat keeps the guard from falling due, so the drain only ever claims the
// guard of a buyer that died or was cut off. Best effort: without a durable
// store (or on a write failure) the buy proceeds unguarded, as before.
func (c *Client) guardSeat(ctx context.Context, tokens ktmbTokens) (context.Context, func()) {
	if !c.pendingEnabled() {
		return ctx, func() {}
	}
	wctx, cancel := detached(ctx, cleanupWriteTimeout)
	defer cancel()
	member, err := c.addPending(wctx, PendingRelease{
		UserData: tokens.UserData, BookingData: tokens.BookingData,
		AltUserData: tokens.UserData, AltBookingData: tokens.BookingData, Guard: true,
	}, holdGuardLease)
	if err != nil {
		c.logger.Error().Err(err).Msg("Could not write the hold guard record: the buy proceeds but can never reach Pay")
		// FAIL CLOSED for Pay: an unguarded hold must never be paid for. The empty
		// guard stays in the context so dropGuard(forPay) refuses.
		return context.WithValue(ctx, guardKey{}, &seatGuard{}), func() {}
	}
	// positive ownership: the token must be durably recorded BEFORE the buy goes on
	owner := uuid.NewString()
	octx, ocancel := detached(ctx, cleanupWriteTimeout)
	defer ocancel()
	if err := c.stateRedis.Client.HSet(octx, c.ownersKey(), member, owner).Err(); err != nil {
		c.logger.Error().Err(err).Msg("Could not record the hold guard owner: the buy proceeds but can never reach Pay")
		g := &seatGuard{member: member} // no owner token: dropGuard(forPay) refuses
		return context.WithValue(ctx, guardKey{}, g), func() {}
	}
	c.stateRedis.Client.Expire(octx, c.ownersKey(), 24*time.Hour)
	g := &seatGuard{member: member, owner: owner}
	hctx, stop := context.WithCancel(ctx)
	go c.heartbeatGuard(hctx, g)
	return context.WithValue(ctx, guardKey{}, g), stop
}

func (c *Client) heartbeatGuard(ctx context.Context, g *seatGuard) {
	tick := time.NewTicker(guardHeartbeat)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		owned, err := c.refreshGuard(ctx, g)
		if err == nil && !owned {
			return // the drain claimed it: the buy no longer owns the seat
		}
	}
}

// refreshGuard pushes the guard's due time out, only while no drain has claimed it
func (c *Client) refreshGuard(ctx context.Context, g *seatGuard) (bool, error) {
	if g.owner == "" {
		return false, nil
	}
	rctx, cancel := detached(ctx, cleanupWriteTimeout)
	defer cancel()
	got, err := guardLiveScript.Run(rctx, c.stateRedis.Client, []string{c.pendingQueue(), c.ownersKey()}, g.member,
		g.owner, "refresh", c.now().Add(holdGuardLease).Unix()).Int()
	return got == 1, err
}

// dropGuard removes the hold's guard record. With forPay it removes it ONLY if
// the drain has not claimed it, and fails otherwise: a drain that claimed the
// guard is cancelling this seat, so it must not be paid for. Without forPay (the
// cleanup's own record has taken over) it removes it unconditionally.
func (c *Client) dropGuard(ctx context.Context, forPay bool) error {
	g, _ := ctx.Value(guardKey{}).(*seatGuard)
	if g == nil {
		return nil // no guard machinery on this path (no durable store)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.member == "" {
		if forPay {
			return fmt.Errorf("the hold guard could not be written: not paying")
		}
		return nil
	}
	dctx, cancel := detached(ctx, cleanupWriteTimeout)
	defer cancel()
	if forPay {
		// Pay needs the guard's ownership token to be present and still ours; a missing
		// token, member or hash (a drain's claim, or any loss) all mean "do not pay"
		if g.owner == "" {
			return fmt.Errorf("no ownership of the hold guard is recorded: not paying")
		}
		got, err := guardLiveScript.Run(dctx, c.stateRedis.Client, []string{c.pendingQueue(), c.ownersKey()}, g.member, g.owner, "drop", 0).Int()
		if err != nil {
			return err
		}
		if got != 1 {
			return fmt.Errorf("the hold guard is no longer this buyer's (claimed by a release drain, or its record is gone): not paying")
		}
	} else if err := c.removePending(dctx, g.member); err != nil {
		return err
	}
	g.member = ""
	return nil
}

// claimHold atomically claims the hold for this worker (SET NX). It returns
// false when another delivery already claimed it (or finished with it), so a
// duplicated queue message can never reach KTMB Buy twice, across workers too.
// An error means ownership could not be determined: the caller must NOT touch
// the seat, because another worker may own (and be paying with) it.
func (c *Client) claimHold(ctx context.Context, id string) (bool, error) {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return true, nil
	}
	var err error
	for i := 0; i < claimAttempts; i++ {
		var ok bool
		ok, err = c.stateRedis.Client.SetNX(ctx, holdKeyPrefix+id, holdClaimed, holdClaimTTL).Result()
		if err == nil {
			return ok, nil
		}
		if ctx.Err() != nil {
			break
		}
		time.Sleep(claimRetryGap)
	}
	return false, err
}

// finishHold moves the claim to its terminal state; it is never removed, so a
// late duplicate stays rejected
func (c *Client) finishHold(ctx context.Context, id string) {
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return
	}
	fctx, cancel := detached(ctx, cleanupWriteTimeout*2)
	defer cancel()
	if err := c.stateRedis.Client.Set(fctx, holdKeyPrefix+id, holdDone, holdClaimTTL).Err(); err != nil {
		c.logger.Error().Err(err).Str("holdId", id).Msg("Failed to mark hold done")
	}
}

// PendingRelease is the durable record of a seat whose KTMB cancel has not been
// confirmed. It lives in a Redis sorted set (score = next attempt time) and is
// removed only once KTMB confirms the cancel.
type PendingRelease struct {
	UserData       string `json:"userData"`
	BookingData    string `json:"bookingData"`
	AltUserData    string `json:"altUserData"`
	AltBookingData string `json:"altBookingData"`
	Attempts       int    `json:"attempts"`
	// Guard marks the write-ahead record of a hold in progress; it keeps the
	// member distinct from the cleanup's own record for the same tokens
	Guard bool `json:"guard,omitempty"`
}

// WithTracker wires the shutdown tracker: each hold being processed is tracked
// so Redis stays open until its durable records (pending release, recovery
// record) have been written
func (c *Client) WithTracker(track func() func()) *Client {
	c.track = track
	return c
}

// WithPendingReleases wires the encryptor for the durable pending-release records
func (c *Client) WithPendingReleases(enc encryptor.Encryptor[PendingRelease]) *Client {
	c.pendEncr = enc
	return c
}

func (c *Client) pendingQueue() string {
	if c.buyerCfg.PendingReleaseQueue != "" {
		return c.buyerCfg.PendingReleaseQueue
	}
	return defaultPendingReleaseQueue
}

func (c *Client) pendingEnabled() bool {
	return c.stateRedis != nil && c.stateRedis.Client != nil && c.pendEncr != nil
}

// tryRelease cancels the KTMB hold with the latest tokens, falling back to the
// original ones; it succeeds only when KTMB answers Cancel status=true
func (c *Client) tryRelease(ctx context.Context, latest, original ktmbTokens) error {
	first := tokensOr(latest, original)
	err := c.release(ctx, first.UserData, first.BookingData)
	if err == nil {
		return nil
	}
	if first != original && original.BookingData != "" {
		if e2 := c.release(ctx, original.UserData, original.BookingData); e2 == nil {
			return nil
		}
	}
	return err
}

// addPending writes the record ahead of the cancel (write-ahead), hidden from
// the drain for the lease. It returns the stored member for removal.
func (c *Client) addPending(ctx context.Context, p PendingRelease, delay time.Duration) (string, error) {
	if !c.pendingEnabled() {
		return "", fmt.Errorf("no durable pending-release store configured")
	}
	enc, err := c.pendEncr.EncryptAny(p)
	if err != nil {
		return "", err
	}
	score := float64(c.now().Add(delay).Unix())
	if err = c.stateRedis.Client.ZAdd(ctx, c.pendingQueue(), redis.Z{Score: score, Member: enc}).Err(); err != nil {
		return "", err
	}
	return enc, nil
}

func (c *Client) removePending(ctx context.Context, member string) error {
	if member == "" {
		return nil
	}
	return c.finishRecord(ctx, member)
}

// finishRecord removes a record and its claim entry together
func (c *Client) finishRecord(ctx context.Context, member string) error {
	pipe := c.stateRedis.Client.TxPipeline()
	pipe.ZRem(ctx, c.pendingQueue(), member)
	pipe.HDel(ctx, c.ownersKey(), member)
	_, err := pipe.Exec(ctx)
	return err
}

// cleanupSeat is the ONE pre-purchase seat cleanup used on every error,
// timeout and cancel path. Order matters under SIGTERM:
//  1. write-ahead: persist the pending-release record FIRST (one fast Redis
//     write, before the drain can close Redis),
//  2. cancel at KTMB on a context detached from cancellation,
//  3. remove the record only when KTMB confirms (Cancel status=true).
//
// A record whose cancel is unconfirmed stays queued and the drain loop retries
// it. It reports whether the seat is confirmed released.
func (c *Client) cleanupSeat(ctx context.Context, why string, latest, original ktmbTokens) bool {
	if c.durableHook != nil {
		c.durableHook()
	}
	first := tokensOr(latest, original)
	wctx, wcancel := detached(ctx, cleanupWriteTimeout)
	member, werr := c.addPending(wctx, PendingRelease{
		UserData: first.UserData, BookingData: first.BookingData,
		AltUserData: original.UserData, AltBookingData: original.BookingData,
	}, pendingLease)
	wcancel()
	if werr != nil {
		c.logger.Error().Err(werr).Str("why", why).Msg("Could not write the pending-release record ahead of the cancel")
	}

	rctx, cancel := detached(ctx, cleanupReleaseTimeout)
	err := c.tryRelease(rctx, latest, original)
	cancel()
	if err == nil {
		if member != "" {
			dctx, dcancel := detached(ctx, cleanupWriteTimeout)
			if e := c.removePending(dctx, member); e != nil {
				// harmless: the drain re-cancels an already released hold
				c.logger.Warn().Err(e).Msg("Failed to clear the pending-release record after a confirmed cancel")
			}
			dcancel()
		}
		c.dropGuardLogged(ctx)
		c.logger.Info().Str("why", why).Msg("Held seat released (KTMB confirmed)")
		c.recordCleanup(ctx, "released")
		return true
	}
	if member != "" {
		// the cleanup's own record carries the retry now; the guard is superseded
		c.dropGuardLogged(ctx)
		c.logger.Error().Err(err).Str("why", why).Msg("Could not confirm the seat release, the durable pending release stays queued")
		c.recordCleanup(ctx, "pending")
		return false
	}
	c.logger.Error().Err(err).Str("why", why).Msg("Could not confirm the seat release and no durable record exists; the seat expires on its own at KTMB")
	c.recordCleanup(ctx, "lost")
	return false
}

func (c *Client) dropGuardLogged(ctx context.Context) {
	if err := c.dropGuard(ctx, false); err != nil {
		// harmless: the drain re-cancels an already released hold after the lease
		c.logger.Warn().Err(err).Msg("Failed to clear the hold guard record")
	}
}

func (c *Client) recordCleanup(ctx context.Context, result string) {
	c.recordCounter(ctx, "buyer_seat_cleanup_total", result)
}

// claimScript takes a due record: it moves its score out by the lease and
// revokes any buyer's ownership token, only if nobody else claimed it first
// (atomic, so concurrent workers never both retry it, and a buyer can never keep
// treating a claimed guard as its own)
var claimScript = redis.NewScript(`
local s = redis.call('ZSCORE', KEYS[1], ARGV[1])
if s and tonumber(s) <= tonumber(ARGV[2]) then
  redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
  redis.call('HDEL', KEYS[2], ARGV[1])
  return 1
end
return 0`)

// drainPendingReleases retries every due pending release. A record is removed
// only after KTMB confirms; a crash mid-retry leaves it to be retried after
// the lease. Records past maxPendingReleaseAttempts are dropped with an error.
func (c *Client) drainPendingReleases(ctx context.Context) {
	if !c.pendingEnabled() {
		return
	}
	rdb := c.stateRedis.Client
	now := c.now()
	due, err := rdb.ZRangeByScore(ctx, c.pendingQueue(), &redis.ZRangeBy{Min: "-inf", Max: fmt.Sprint(now.Unix()), Count: pendingBatch}).Result()
	if err != nil {
		c.logger.Error().Err(err).Msg("Pending release drain failed")
		return
	}
	for _, member := range due {
		got, e := claimScript.Run(ctx, rdb, []string{c.pendingQueue(), c.ownersKey()}, member, now.Unix(), now.Add(pendingLease).Unix()).Int()
		if e != nil || got != 1 {
			continue
		}
		p, e := c.pendEncr.DecryptAny(member)
		if e != nil {
			c.logger.Error().Err(e).Msg("Dropping an unreadable pending release")
			_ = c.finishRecord(ctx, member)
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, cleanupReleaseTimeout)
		e = c.tryRelease(rctx, ktmbTokens{p.UserData, p.BookingData}, ktmbTokens{p.AltUserData, p.AltBookingData})
		cancel()
		if e == nil {
			_ = c.finishRecord(ctx, member)
			c.logger.Info().Int("attempts", p.Attempts+1).Msg("Pending seat release confirmed")
			c.recordCleanup(ctx, "drained")
			continue
		}
		p.Attempts++
		if p.Attempts >= maxPendingReleaseAttempts {
			c.logger.Error().Err(e).Int("attempts", p.Attempts).Msg("Giving up on a pending seat release (it expires on its own at KTMB)")
			c.recordCleanup(ctx, "abandoned")
			_ = c.finishRecord(ctx, member)
			continue
		}
		// re-queue with the bumped attempt BEFORE removing the old record
		backoff := time.Duration(1<<min(p.Attempts, 6)) * 15 * time.Second
		if _, e2 := c.addPending(ctx, p, backoff); e2 != nil {
			continue // the old record stays and is retried after its lease
		}
		_ = c.finishRecord(ctx, member)
	}
}
