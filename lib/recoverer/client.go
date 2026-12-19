package recoverer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/featureq"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/payintent"
	"github.com/AtomiCloud/nitrite.tin/lib/session"
	"github.com/AtomiCloud/nitrite.tin/lib/walletlow"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/telemetry"
	"github.com/redis/go-redis/v9"
	"github.com/robfig/cron"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
)

// Client drains the recover queue on a cron and resolves each parked booking:
// force-complete when the ticket is provably ours, mark duplicate when the
// ticket is not on our KTMB account (the passenger holds it elsewhere), and
// park for a human when nothing can be decided safely.
//
// SINGLE REPLICA ONLY. The drain pops with a destructive RPop and the sweep's
// queued-skip / handled-skip dedup assumes the drain and sweep run sequentially
// in one process. Running more than one recoverer concurrently would let two
// drains double-pop and a sweep weak-process an item another replica is
// handling — risking a wrongful refund. Keep replicaCount at 1 (see the Helm
// values); do not add an HPA.
type Client struct {
	ktmb             ktmb.Ktmb
	session          *session.Session
	stateRedis       *otelredis.OtelRedis
	streamRedis      *otelredis.OtelRedis
	zinc             *zinc.Client
	encr             encryptor.Encryptor[lib.RecoverDto]
	otelConfigurator *telemetry.OtelConfigurator
	logger           *zerolog.Logger
	config           config.RecovererConfig
	enricher         config.EnricherConfig
	psm              string
	loc              *time.Location
	// printTicket overrides KTMB ticket printing (tests only); nil = real KTMB
	printTicket func(ctx context.Context, bookingNo, ticketNo string) ([]byte, error)
	// walletLow overrides the KTMB wallet-low hold check (tests only); nil =
	// read the shared flag (lib/walletlow) from main redis
	walletLow func(ctx context.Context) bool
	// slotAware mirrors buyer.slotAware: feature rows can exist, so the bulk expiry must know which
	// bookings carry a feature item before it runs. Off = a feature-index failure never blocks the
	// ordinary expiry.
	slotAware bool
	// pendingFeature holds items whose requeue failed EVERYWHERE (queue and outbox share Redis): kept in
	// memory with what their pass discovered and retried on the next tick
	pendingMu       sync.Mutex
	pendingFeature  map[string]lib.RecoverDto
	superseded      map[string]bool
	classifyRetries map[string]*classifyState
	// failPersist makes every feature item payload update fail (tests only)
	failPersist bool
	// featureQ overrides the feature recover queue (tests only); nil = built from stateRedis
	featureQ *featureq.Queue
	// scanFn overrides the KTMB ticket scan (tests only); nil = real KTMB
	scanFn func(ctx context.Context, target time.Time, direction, passport string) ([]foundTicket, error)
}

func New(k ktmb.Ktmb, s *session.Session, stateRedis, streamRedis *otelredis.OtelRedis,
	zClient *zinc.Client, encr encryptor.Encryptor[lib.RecoverDto], otelConfigurator *telemetry.OtelConfigurator,
	logger *zerolog.Logger, cfg config.RecovererConfig, enricher config.EnricherConfig, psm string,
	loc *time.Location) *Client {
	return &Client{
		ktmb:             k,
		session:          s,
		stateRedis:       stateRedis,
		streamRedis:      streamRedis,
		zinc:             zClient,
		encr:             encr,
		otelConfigurator: otelConfigurator,
		logger:           logger,
		config:           cfg,
		enricher:         enricher,
		psm:              psm,
		loc:              loc,
	}
}

func (c *Client) Start(ctx context.Context) error {
	shutdown, err := c.otelConfigurator.Configure(ctx)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to configure telemetry")
		return err
	}
	defer func() {
		deferErr := telemetry.Flush(ctx, shutdown)
		if deferErr != nil {
			panic(deferErr)
		}
	}()

	// buffered for both tick types so a coincident drain+sweep at the top of the
	// hour neither blocks nor drops the sweep
	ch := make(chan string, 2)

	cr := cron.New()
	if err = cr.AddFunc(c.config.DrainCron, func() {
		select {
		case ch <- "drain":
		default:
		}
	}); err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("cron", c.config.DrainCron).Msg("Failed to schedule recoverer drain cron")
		return err
	}
	if err = cr.AddFunc(c.config.SweepCron, func() {
		select {
		case ch <- "sweep":
		default:
		}
	}); err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("cron", c.config.SweepCron).Msg("Failed to schedule recoverer sweep cron")
		return err
	}
	cr.Start()
	defer cr.Stop()

	// run a full drain+sweep once on startup so a redeploy doesn't wait a period
	ch <- "sweep"

	// admin KTMB account checks arrive on their own queue but are answered
	// here, one at a time between cycles, so the recoverer stays sequential
	checks := make(chan checkRequest)
	if c.config.CheckQueueName != "" && c.streamRedis != nil {
		go c.popChecks(ctx, checks)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case req := <-checks:
			c.answerCheck(ctx, req)
		case trigger := <-ch:
			c.logger.Info().Ctx(ctx).Str("trigger", trigger).Msg("Recoverer cycle starting")
			// both ticks drain (fast path); only the sweep tick reconciles zinc.
			handled, drainErr := c.Drain(ctx)
			if drainErr != nil {
				c.logger.Error().Ctx(ctx).Err(drainErr).Msg("Recoverer drain failed")
			}
			// multi-slot / party items live on their own leased queue
			featureHandled, featureErr := c.DrainFeature(ctx)
			if featureErr != nil {
				c.logger.Error().Ctx(ctx).Err(featureErr).Msg("Recoverer feature drain failed")
			}
			for id := range featureHandled {
				handled[id] = true
			}
			// recycled bookings that never found a seat must still end (as
			// Duplicate) once their retry window / departure lead runs out,
			// never wait in Pending for the post-departure refund
			if expireErr := c.ExpireRecovery(ctx); expireErr != nil {
				c.logger.Error().Ctx(ctx).Err(expireErr).Msg("Recoverer recovery expiry failed")
			}
			if trigger == "sweep" {
				// safety net: the queue is a fast-path hint (destructive RPop), so
				// a lost item would strand a booking in Recovering forever.
				// Reconcile against zinc, the durable source of truth — skipping
				// bookings this drain just handled (their queue item carries the
				// buyer's deterministic ticket identifiers, which the zinc
				// reconstruction lacks) and those still on the queue.
				if sweepErr := c.Sweep(ctx, handled); sweepErr != nil {
					c.logger.Error().Ctx(ctx).Err(sweepErr).Msg("Recoverer sweep failed")
				}
				// second safety net: Completed bookings whose ticket file is
				// missing (lost from storage or completed without an upload) are
				// repaired by re-downloading the PDF from KTMB. Idempotent and
				// read-mostly, so the sweep cadence is a fine fit.
				if repairErr := c.Repair(ctx); repairErr != nil {
					c.logger.Error().Ctx(ctx).Err(repairErr).Msg("Recoverer ticket repair failed")
				}
			}
			c.logger.Info().Ctx(ctx).Str("trigger", trigger).Msg("Recoverer cycle complete")
		}
	}
}

// Drain pops every item currently on the recover queue and processes each.
// Per-item failures are re-queued (with an attempt cap), never dropped. It
// returns the set of BookingIds it touched this cycle so the sweep can skip
// them (their queue item carries stronger info than the zinc reconstruction).
func (c *Client) Drain(ctx context.Context) (map[string]bool, error) {
	tracer := otel.Tracer(c.psm)
	handled := map[string]bool{}

	// cap at the queue length observed at the start so re-queued items are not
	// re-processed within the same drain
	length, err := c.stateRedis.LLen(ctx, c.config.QueueName).Result()
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("queue", c.config.QueueName).Msg("Failed to read recover queue length")
		return handled, err
	}
	c.logger.Info().Ctx(ctx).Int64("length", length).Str("queue", c.config.QueueName).Msg("Draining recover queue")

	for i := int64(0); i < length; i++ {
		found, popErr := c.stateRedis.QueuePopNoWait(ctx, tracer, c.config.QueueName, func(ctx context.Context, message json.RawMessage) error {
			var enc string
			if e := json.Unmarshal(message, &enc); e != nil {
				c.logger.Error().Ctx(ctx).Err(e).Msg("Failed to unmarshal recover queue message")
				return nil // malformed: drop — the sweep re-derives from zinc
			}
			dto, e := c.encr.DecryptAny(enc)
			if e != nil {
				c.logger.Error().Ctx(ctx).Err(e).Msg("Failed to decrypt recover queue message")
				return nil // undecryptable: drop — the sweep re-derives from zinc
			}
			handled[dto.BookingId] = true
			c.logger.Info().Ctx(ctx).Str("bookingId", dto.BookingId).Int("attempts", dto.Attempts).Msg("Processing recover item")
			resolved, pErr := c.processTracked(ctx, dto)
			if pErr != nil {
				c.requeueAfter(ctx, resolved, pErr, "Failed to process recover item, requeueing")
			}
			return nil
		})
		if popErr != nil {
			c.logger.Error().Ctx(ctx).Err(popErr).Msg("Failed to pop recover queue")
			return handled, popErr
		}
		if !found {
			break
		}
	}
	return handled, nil
}

// Sweep reconciles against zinc: every booking still in Recovering is
// re-derived and re-processed, so a booking whose queue item was lost (crash
// mid-drain, requeue push failure, malformed message) is never stranded.
// zinc — not the queue — is the durable source of truth for booking state.
// skip holds BookingIds already handled by the drain this cycle: their live
// queue item carries the buyer's deterministic ticket identifiers, so
// re-deriving them here (BookingNo unknown) would take a strictly weaker path.
func (c *Client) Sweep(ctx context.Context, skip map[string]bool) error {
	bookings, err := c.listRecovering(ctx)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to list recovering bookings for sweep")
		return err
	}
	// a buyer that paid but could not park its booking before a hard drain leaves
	// it in Buying: reconcile those by ticket lookup too (best effort; the
	// helium reverter only recycles Buying bookings that carry no ticket risk)
	minutes := int32(c.config.StuckBuyingMinutes)
	if minutes <= 0 {
		minutes = defaultStuckBuyingMinutes
	}
	if stuck, serr := c.listStuckBuying(ctx, minutes); serr != nil {
		c.logger.Error().Ctx(ctx).Err(serr).Msg("Failed to list stuck Buying bookings for sweep")
	} else {
		bookings = append(bookings, stuck...)
	}
	if len(bookings) == 0 {
		return nil
	}
	// Also skip any booking that still has a live queue item — parked
	// concurrently by the buyer after the drain's snapshot, or left behind by a
	// drain error. park() pushes the queue item BEFORE the Recovering
	// transition, so every such booking we see as Recovering is captured here;
	// leaving it for the next drain preserves its deterministic ticket
	// identifiers instead of taking the weaker zinc-reconstructed scan path.
	queued, err := c.queuedBookingIds(ctx)
	if err != nil {
		// don't risk the weak path on a partial view of live items
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to read live queue items, skipping sweep this cycle")
		return err
	}

	c.logger.Info().Ctx(ctx).Int("count", len(bookings)).Msg("Sweeping recovering bookings")
	for _, b := range bookings {
		dto := ReconstructDto(b)
		if p, ok := c.pendingFor(dto); ok {
			dto = p // a failed requeue's enriched item, not a bare reconstruction
		}
		if dto.BookingId == "" || skip[dto.BookingId] || queued[dto.BookingId] || c.featureQueued(ctx, dto) {
			continue
		}
		if resolved, err := c.processTracked(ctx, dto); err != nil {
			// requeue with an attempt count so the failure is durably counted:
			// repeated failures escalate to RequireManualIntervention (§5.7)
			// instead of silently retrying every sweep forever. The live queue
			// item also makes the next cycle's drain (not the sweep) retry it.
			c.requeueAfter(ctx, resolved, err, "Sweep failed to process recovering booking, requeueing with attempt count")
		}
	}
	return nil
}

// ExpireRecovery asks zinc to end every recycled booking still in Pending
// whose recovery window (from its first duplicate-passport rejection) or
// departure lead has run out, as Duplicate (full refund). zinc owns the
// window and re-guards each booking transactionally, so this is idempotent
// and safe to call every drain tick.
func (c *Client) ExpireRecovery(ctx context.Context) error {
	// per-booking exclusion: a booking with a feature recover item queued or claimed is never ended
	// here (zinc leaves the listed ids alone: ?exclude=<id,id>); nothing queued = the call is unchanged
	exclude, err := c.featureBookings(ctx)
	switch {
	case err != nil && c.slotAware:
		// feature rows can exist and the exclusions are unknown: skip THIS tick only
		c.logger.Error().Ctx(ctx).Err(err).Str("alert", "feature_expiry_skipped").Msg("Could not read the feature queue index: skipping the bulk recovery expiry this tick")
		return nil
	case err != nil:
		// slotAware is off: ordinary expiry must not depend on the feature index
		c.logger.Warn().Ctx(ctx).Err(err).Msg("Could not read the feature queue index (slotAware is off): expiring without exclusions")
		exclude = nil
	case len(exclude) > maxExpireExclude && !c.slotAware:
		// slotAware is off: ordinary expiry always runs (feature items should not exist at all)
		c.logger.Error().Ctx(ctx).Int("excluded", len(exclude)).Msg("More feature bookings than zinc accepts in one exclude list while slotAware is off: expiring without exclusions")
		exclude = nil
	case len(exclude) > maxExpireExclude:
		c.logger.Error().Ctx(ctx).Str("alert", "feature_expiry_skipped").Int("excluded", len(exclude)).Msg("More feature bookings than zinc accepts in one exclude list: skipping the bulk recovery expiry this tick")
		return nil
	}
	if c.holdForWallet(ctx) {
		c.logger.Warn().Ctx(ctx).Msg("KTMB wallet is low: not expiring recycled bookings (held, not refunded as Duplicate)")
		return nil
	}
	resp, err := c.zinc.PostApiVVersionBookingRecoveryExpire(ctx, "1.0", zinc.WithExclude(exclude))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to expire recycled bookings: status %d: %s", resp.StatusCode, safelog.Body(body))
	}
	var expired []zinc.BookingPrincipalRes
	if err := json.Unmarshal(body, &expired); err != nil {
		return err
	}
	for _, b := range expired {
		c.logger.Warn().Ctx(ctx).Str("bookingId", b.Id.String()).Int32("recoveryRetries", lib.Deref(b.RecoveryRetries)).
			Msg("Recycled booking ran out of its recovery window, ended as Duplicate")
	}
	return nil
}

// queuedBookingIds returns the BookingIds of every recover record currently on
// the queue (decrypting each envelope). Used by the sweep to avoid re-deriving
// a booking that still has a live, stronger queue item.
func (c *Client) queuedBookingIds(ctx context.Context) (map[string]bool, error) {
	ids := map[string]bool{}
	vals, err := c.stateRedis.LRange(ctx, c.config.QueueName, 0, -1).Result()
	if err != nil {
		return ids, err
	}
	for _, v := range vals {
		var msg otelredis.OtelRedisMessage
		if e := json.Unmarshal([]byte(v), &msg); e != nil {
			continue
		}
		enc, ok := msg.Message.(string)
		if !ok {
			continue
		}
		dto, e := c.encr.DecryptAny(enc)
		if e != nil {
			continue
		}
		ids[dto.BookingId] = true
	}
	return ids, nil
}

// requeueAfter requeues an item whose processing returned err. An item that is
// only waiting out the uncertain-payment grace keeps its attempt count: waiting
// is not a failure and must never run its budget out into manual intervention.
func (c *Client) requeueAfter(ctx context.Context, dto lib.RecoverDto, err error, msg string) {
	var wait *uncertainWaitError
	if errors.As(err, &wait) {
		c.logger.Info().Ctx(ctx).Str("bookingId", dto.BookingId).Str("uncertainSince", wait.since).Msg("Payment outcome uncertain, item waits out the grace without spending an attempt")
		c.requeueItem(ctx, dto, false)
		return
	}
	var classify *classifyRetryError
	if errors.As(err, &classify) {
		c.noteClassifyRetry(ctx, dto)
		c.logger.Warn().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Classification needs a retry, the item keeps its identifiers and spends no attempt")
		c.requeueItem(ctx, dto, false)
		return
	}
	c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg(msg)
	c.requeue(ctx, dto)
}

// requeue pushes the item back with an incremented attempt counter; past the
// cap the booking is parked as RequireManualIntervention instead
func (c *Client) requeue(ctx context.Context, dto lib.RecoverDto) { c.requeueItem(ctx, dto, true) }

// parkExhausted parks an item that ran out of attempts, in the status the booking
// has NOW (zinc re-checks it in the transition's transaction). It reports whether
// the item is finished; false keeps it on the queue.
//
//   - a booking the robot still holds (Recovering/Buying) is parked;
//   - a booking back in Pending, or any other non-terminal status, was recycled or
//     moved meanwhile and belongs to the pipeline again, so the item is dropped;
//   - BUT an item carrying a PROVEN ticket is never dropped: it is the only proof the
//     ticket exists. It is parked in whatever non-terminal status the booking is in
//     (a human reconciles it), and kept queued when that is refused.
func (c *Client) parkExhausted(ctx context.Context, dto lib.RecoverDto) bool {
	b, status, err := c.getBooking(ctx, dto.BookingId)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Failed to read the booking of an exhausted item, re-queueing anyway")
		return false
	}
	if status == http.StatusNotFound || b == nil {
		return true
	}
	st := lib.Deref(b.Principal.Status)
	if terminalStatuses[st] {
		return true
	}
	if st != "Recovering" && st != "Buying" && !provenTicket(dto) {
		c.logger.Warn().Ctx(ctx).Str("bookingId", dto.BookingId).Str("status", st).Msg("Exhausted item's booking is no longer held by the robot, dropping it")
		return true
	}
	if dto.AttemptId == "" { // a card booking needs its attempt id: resolve it from zinc
		dto, _ = c.withZincAttempt(ctx, dto)
	}
	if err := c.parkItem(ctx, dto, st); err != nil {
		// keep it on the queue rather than lose it
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Failed to park exhausted item, re-queueing anyway")
		return false
	}
	return true
}

func (c *Client) requeueItem(ctx context.Context, dto lib.RecoverDto, countAttempt bool) {
	if countAttempt {
		dto.Attempts++
	}
	// an item that carries ticket numbers is never parked-and-dropped here: zinc may hold no evidence of
	// them, so it goes back to the leased feature queue, whose retry budget dead-letters it WITH them
	carriesNumbers := dto.Feature && (dto.BookingNo != "" || dto.TicketNo != "")
	if countAttempt && dto.Attempts >= c.config.MaxAttempts && !carriesNumbers {
		c.logger.Error().Ctx(ctx).Str("bookingId", dto.BookingId).Int("attempts", dto.Attempts).
			Msg("Recover item exceeded max attempts, parking for manual intervention")
		if c.parkExhausted(ctx, dto) {
			return
		}
	}

	if dto.Feature {
		c.requeueFeatureDurably(ctx, dto)
		return
	}
	enc, err := c.encr.EncryptAny(dto)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Failed to encrypt recover dto for requeue")
		return
	}
	tracer := otel.Tracer(c.psm)
	// The queue is the sole durable store of this item's attempt count, so a
	// transient Redis failure here would silently reset §5.7 escalation the next
	// sweep (which reconstructs Attempts:0 from zinc). Retry a few times before
	// giving up; a total failure still leaves the booking Recovering in zinc, so
	// the next sweep re-derives and re-processes it.
	for attempt := 0; attempt < recoverRequeueRetries; attempt++ {
		if _, err = c.stateRedis.QueuePush(ctx, tracer, c.config.QueueName, enc); err == nil {
			return
		}
		c.logger.Error().Ctx(ctx).Err(err).Int("attempt", attempt).Str("bookingId", dto.BookingId).Msg("Failed to requeue recover dto, retrying")
		select {
		case <-ctx.Done():
			c.logger.Error().Ctx(ctx).Err(ctx.Err()).Str("bookingId", dto.BookingId).Msg("Requeue aborted by context; item stays Recovering in zinc for the next sweep")
			return
		case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		}
	}
	c.logger.Error().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("Failed to requeue recover dto after retries; item stays Recovering in zinc for the next sweep")
}

// recoverRequeueRetries bounds how many times requeue retries a failed Redis
// push before falling back to zinc's durable Recovering status.
const recoverRequeueRetries = 3

// holdForWallet reports whether the "KTMB wallet is low" flag (raised by the
// buyer when KTMB refuses payment for an empty wallet) is up. While it is,
// bookings are HELD, never refunded as Duplicate: duplicate-passport
// rejections in that window are typically our own unpaid reservations, not a
// ticket the passenger holds elsewhere. A redis error reads as "held" — the
// cautious side is a manual-intervention park, never a refund.
func (c *Client) holdForWallet(ctx context.Context) bool {
	if c.walletLow != nil {
		return c.walletLow(ctx)
	}
	if c.stateRedis == nil || c.stateRedis.Client == nil {
		return false
	}
	low, err := walletlow.IsLow(ctx, c.stateRedis.Client)
	if err != nil {
		c.logger.Error().Ctx(ctx).Err(err).Msg("Failed to read the KTMB wallet-low hold flag, holding to be safe")
		return true
	}
	return low
}

// maxExpireExclude is how many booking ids zinc accepts in one ?exclude= (more is a 400)
const maxExpireExclude = 500

// SetSlotAware mirrors buyer.slotAware (cmds wires it)
func (c *Client) SetSlotAware(on bool) { c.slotAware = on }

// requeueFeatureDurably keeps an item (and what its pass discovered) alive: the enqueue is retried and,
// when the feature queue stays unavailable, the encrypted item goes to the pay-intent outbox (a buyer's
// drain promotes it). Only when both fail is it left to the next sweep, with a loud alert.
func (c *Client) requeueFeatureDurably(ctx context.Context, dto lib.RecoverDto) (durable bool) {
	var err error
	for i := 0; i < recoverRequeueRetries; i++ {
		if err = c.enqueueFeature(ctx, dto); err == nil {
			return true
		}
		time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
	}
	if c.stateRedis != nil && c.stateRedis.Client != nil {
		dto.Feature = true
		if enc, eerr := c.encr.EncryptAny(dto); eerr == nil {
			if zerr := c.stateRedis.Client.ZAdd(ctx, payintent.DefaultQueue, redis.Z{Score: float64(time.Now().Unix()), Member: enc}).Err(); zerr == nil {
				c.logger.Warn().Ctx(ctx).Err(err).Str("bookingId", dto.BookingId).Msg("The feature queue is unavailable: the item was parked in the pay-intent outbox")
				return true
			}
		}
	}
	c.logger.Error().Ctx(ctx).Err(err).Str("alert", "feature_requeue_failed").Str("bookingId", dto.BookingId).Msg("ALERT: failed to requeue the feature recover item anywhere; keeping it in memory and retrying on the next tick")
	c.pendingMu.Lock()
	if c.pendingFeature == nil {
		c.pendingFeature = map[string]lib.RecoverDto{}
	}
	c.pendingFeature[dto.BookingId+"|"+dto.AttemptId] = dto
	c.pendingMu.Unlock()
	return false
}

// markSuperseded remembers that a claimed entry's enriched copy is durably stored elsewhere: when the
// original resurfaces (reclaim after Redis recovers) it is acknowledged instead of worked or alerted.
func (c *Client) markSuperseded(id string) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	if c.superseded == nil {
		c.superseded = map[string]bool{}
	}
	c.superseded[id] = true
}

func (c *Client) isSuperseded(id string) bool {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	return c.superseded[id]
}

func (c *Client) clearSuperseded(id string) {
	c.pendingMu.Lock()
	delete(c.superseded, id)
	c.pendingMu.Unlock()
}

const (
	classifyStuckRetries = 10
	classifyStuckAfter   = 30 * time.Minute
)

type classifyState struct {
	n     int
	since time.Time
}

// noteClassifyRetry counts consecutive classification retries of one booking+attempt and raises the
// feature_classify_stuck alert (still without parking) after N retries or T minutes, then every N more.
func (c *Client) noteClassifyRetry(ctx context.Context, dto lib.RecoverDto) {
	k := dto.BookingId + "|" + dto.AttemptId
	c.pendingMu.Lock()
	if c.classifyRetries == nil {
		c.classifyRetries = map[string]*classifyState{}
	}
	st := c.classifyRetries[k]
	if st == nil {
		st = &classifyState{since: time.Now()}
		c.classifyRetries[k] = st
	}
	st.n++
	n, since := st.n, st.since
	c.pendingMu.Unlock()
	if n%classifyStuckRetries == 0 || (n > 1 && time.Since(since) >= classifyStuckAfter && n%classifyStuckRetries == 1) {
		c.logger.Error().Ctx(ctx).Str("alert", "feature_classify_stuck").Str("bookingId", dto.BookingId).Str("attemptId", dto.AttemptId).
			Int("retries", n).Dur("for", time.Since(since)).
			Msg("ALERT: the booking cannot be classified (machine read and attempt record keep failing); retrying forever without parking, a human should look")
	}
}

func (c *Client) clearClassifyRetries(dto lib.RecoverDto) {
	c.pendingMu.Lock()
	delete(c.classifyRetries, dto.BookingId+"|"+dto.AttemptId)
	c.pendingMu.Unlock()
}

// flushPendingFeature retries the items whose requeue failed everywhere (called every drain and sweep)
func (c *Client) flushPendingFeature(ctx context.Context) {
	c.pendingMu.Lock()
	items := make(map[string]lib.RecoverDto, len(c.pendingFeature))
	for k, v := range c.pendingFeature {
		items[k] = v
	}
	c.pendingMu.Unlock()
	for k, dto := range items {
		if err := c.enqueueFeature(ctx, dto); err != nil {
			continue // still failing: stays in memory
		}
		c.pendingMu.Lock()
		delete(c.pendingFeature, k)
		c.pendingMu.Unlock()
	}
}

// pendingFor returns the in-memory item of a booking whose requeue failed (the sweep uses it instead
// of a bare reconstruction, so what the failed pass discovered is not lost)
func (c *Client) pendingFor(dto lib.RecoverDto) (lib.RecoverDto, bool) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	p, ok := c.pendingFeature[dto.BookingId+"|"+dto.AttemptId]
	return p, ok
}
