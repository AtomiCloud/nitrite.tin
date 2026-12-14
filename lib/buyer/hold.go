package buyer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"go.opentelemetry.io/otel"
)

const (
	holdKeyPrefix = "buyer:hold:"
	// holdClaimTTL outlives any KTMB hold, so a duplicate delivery is rejected
	// for as long as the seat could still exist
	holdClaimTTL = 24 * time.Hour
	holdClaimed  = "claimed"
	holdDone     = "done"

	// cleanupReleaseTimeout + cleanupPersistTimeout fit inside the 5 s SIGTERM
	// drain budget
	cleanupReleaseTimeout = 3 * time.Second
	cleanupPersistTimeout = 2 * time.Second

	defaultPendingReleaseQueue = "buyer-pending-release"
	maxPendingReleaseAttempts  = 20
	pendingDrainInterval       = 30 * time.Second
)

// holdID is a stable id for a KTMB hold. BookingData identifies the reservation
// and does not change between the reserver pushing it and a duplicate LPUSH.
func holdID(bookingData string) string {
	sum := sha256.Sum256([]byte(bookingData))
	return hex.EncodeToString(sum[:16])
}

// claimHold atomically claims the hold for this worker (SET NX). It returns
// false when another delivery already claimed it (or finished with it), so a
// duplicated queue message can never reach KTMB Buy twice, across workers too.
func (c *Client) claimHold(ctx context.Context, id string) (bool, error) {
	if c.mainRedis == nil || c.mainRedis.Client == nil {
		return true, nil
	}
	return c.mainRedis.Client.SetNX(ctx, holdKeyPrefix+id, holdClaimed, holdClaimTTL).Result()
}

// finishHold moves the claim to its terminal state; it is never removed, so a
// late duplicate stays rejected
func (c *Client) finishHold(ctx context.Context, id string) {
	if c.mainRedis == nil || c.mainRedis.Client == nil {
		return
	}
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupPersistTimeout)
	defer cancel()
	if err := c.mainRedis.Client.Set(fctx, holdKeyPrefix+id, holdDone, holdClaimTTL).Err(); err != nil {
		c.logger.Error().Err(err).Str("holdId", id).Msg("Failed to mark hold done")
	}
}

// PendingRelease is the durable record of a seat whose KTMB cancel could not be
// confirmed before shutdown; the drain loop keeps retrying it
type PendingRelease struct {
	UserData       string `json:"userData"`
	BookingData    string `json:"bookingData"`
	AltUserData    string `json:"altUserData"`
	AltBookingData string `json:"altBookingData"`
	Attempts       int    `json:"attempts"`
}

// WithPendingReleases wires the encryptor for the durable pending-release queue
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

// cleanupSeat is the ONE pre-purchase seat cleanup used on every error,
// timeout and cancel path. It runs on a context detached from cancellation
// (SIGTERM must not skip it) under short timeouts that fit the drain budget.
// A cancel is only counted when KTMB confirms it; otherwise a durable
// pending-release record is queued and retried by the drain loop.
// It reports whether the seat is confirmed released.
func (c *Client) cleanupSeat(ctx context.Context, why string, latest, original ktmbTokens) bool {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupReleaseTimeout)
	err := c.tryRelease(rctx, latest, original)
	cancel()
	if err == nil {
		c.logger.Info().Str("why", why).Msg("Held seat released (KTMB confirmed)")
		c.recordCleanup(ctx, "released")
		return true
	}
	c.logger.Error().Err(err).Str("why", why).Msg("Could not confirm the seat release, queueing a durable pending release")
	pctx, pcancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupPersistTimeout)
	defer pcancel()
	if perr := c.persistPendingRelease(pctx, PendingRelease{
		UserData: tokensOr(latest, original).UserData, BookingData: tokensOr(latest, original).BookingData,
		AltUserData: original.UserData, AltBookingData: original.BookingData,
	}); perr != nil {
		c.logger.Error().Err(perr).Str("why", why).Msg("Failed to persist the pending release; the seat expires on its own at KTMB")
		c.recordCleanup(ctx, "lost")
		return false
	}
	c.recordCleanup(ctx, "pending")
	return false
}

func (c *Client) recordCleanup(ctx context.Context, result string) {
	c.recordCounter(ctx, "buyer_seat_cleanup_total", result)
}

func (c *Client) persistPendingRelease(ctx context.Context, p PendingRelease) error {
	if c.mainRedis == nil || c.mainRedis.Client == nil || c.pendEncr == nil {
		return fmt.Errorf("no durable pending-release store configured")
	}
	enc, err := c.pendEncr.EncryptAny(p)
	if err != nil {
		return err
	}
	_, err = c.mainRedis.QueuePush(ctx, otel.Tracer(c.psm), c.pendingQueue(), enc)
	return err
}

// drainPendingReleases retries every queued pending release once; records that
// still cannot be confirmed are re-queued (bounded attempts)
func (c *Client) drainPendingReleases(ctx context.Context) {
	if c.mainRedis == nil || c.mainRedis.Client == nil || c.pendEncr == nil {
		return
	}
	n, err := c.mainRedis.Client.LLen(ctx, c.pendingQueue()).Result()
	if err != nil || n == 0 {
		return
	}
	tracer := otel.Tracer(c.psm)
	for i := int64(0); i < n; i++ {
		_, perr := c.mainRedis.QueuePopNoWait(ctx, tracer, c.pendingQueue(), func(ctx context.Context, message json.RawMessage) error {
			var enc string
			if e := json.Unmarshal(message, &enc); e != nil {
				return e
			}
			p, e := c.pendEncr.DecryptAny(enc)
			if e != nil {
				return e
			}
			rctx, cancel := context.WithTimeout(ctx, cleanupReleaseTimeout)
			defer cancel()
			if e = c.tryRelease(rctx, ktmbTokens{p.UserData, p.BookingData}, ktmbTokens{p.AltUserData, p.AltBookingData}); e == nil {
				c.logger.Info().Int("attempts", p.Attempts+1).Msg("Pending seat release confirmed")
				c.recordCleanup(ctx, "drained")
				return nil
			}
			p.Attempts++
			if p.Attempts >= maxPendingReleaseAttempts {
				c.logger.Error().Err(e).Int("attempts", p.Attempts).Msg("Giving up on a pending seat release (it expires on its own at KTMB)")
				c.recordCleanup(ctx, "abandoned")
				return nil
			}
			return c.persistPendingRelease(ctx, p)
		})
		if perr != nil {
			c.logger.Error().Err(perr).Msg("Pending release drain failed")
			return
		}
	}
}
