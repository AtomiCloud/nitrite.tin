// Package featureq is the durable, leased queue of recover items for multi-slot and
// party ("feature") bookings (nitrite.zinc docs/plans/multi-slot-booking.md §5).
//
// It exists because a feature row that reached KTMB Pay is never re-opened for
// another train: its recover item is the only thing standing between a paid ticket
// and a refund of a customer who holds one. The plain `recover` queue pops
// destructively (a crash between pop and zinc commit loses the item), so feature
// items live here instead:
//
//   - Enqueue routes an item here at the moment it is created (the buyer's park and a
//     pay-intent promotion). The envelope carries bookingId and attemptId in clear next
//     to the encrypted payload, so no worker has to decrypt to route, dedupe or defer.
//   - Claim moves an item into the processing sorted set (score = lease expiry) under a
//     fresh lease token; Heartbeat pushes the expiry out while the worker lives.
//   - Reclaim returns every expired claim (a dead worker's) to the queue, or to the
//     dead-letter list once its retry budget is spent. Any worker may run it.
//   - Ack removes an item and REQUIRES the claim's lease token: a worker whose claim was
//     reclaimed can never remove (or re-queue) the item the next worker now owns. Callers
//     ack only after zinc committed the outcome (a transition or attempt-evidence).
//   - Has answers "is an item for this booking+attempt queued or claimed?", which tin's
//     weaker sweeps (pay-intent drain, recoverer sweep) use to defer.
//
// All state lives on the persistent STATE cache.
package featureq

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// DefaultName is the base name of the queue (its sibling keys hang off it)
const DefaultName = "recover-feature"

// Item is one claimed (or just enqueued) entry
type Item struct {
	// ID identifies the entry across retries
	ID        string
	BookingID string
	AttemptID string
	// Payload is the encrypted recover record
	Payload string
	// Token is the lease token of the claim (empty before a claim)
	Token string
	// Attempts is how many failed passes / reclaimed claims the entry already had
	Attempts int
	// Member is the stored string; Ack/Nack/Heartbeat address the entry by it
	Member string
	// Deadline is the lease expiry exactly as persisted in Redis (whole seconds, computed from the
	// instant BEFORE the Redis call, so it never exceeds what Redis holds). Claim and every
	// successful Heartbeat set it; a worker enforces it locally.
	Deadline time.Time
}

// Queue is a handle on one feature queue
type Queue struct {
	rdb  redis.Cmdable
	base string
}

// New returns the queue named base ("" = DefaultName)
func New(rdb redis.Cmdable, base string) *Queue {
	if base == "" {
		base = DefaultName
	}
	return &Queue{rdb: rdb, base: base}
}

func (q *Queue) queueKey() string      { return q.base }
func (q *Queue) processingKey() string { return q.base + ":processing" }
func (q *Queue) leasesKey() string     { return q.base + ":leases" }
func (q *Queue) attemptsKey() string   { return q.base + ":attempts" }
func (q *Queue) indexKey() string      { return q.base + ":index" }

// DeadKey is the dead-letter list (entries that spent their retry budget)
func (q *Queue) DeadKey() string { return q.base + ":dead" }

func attemptOrDash(attemptID string) string {
	if attemptID == "" {
		return "-"
	}
	return attemptID
}

func indexField(bookingID, attemptID string) string {
	return bookingID + "|" + attemptOrDash(attemptID)
}

// member is "<id> <bookingId> <attemptId>\n<payload>": the routing fields in clear
func member(id, bookingID, attemptID, payload string) string {
	return id + " " + bookingID + " " + attemptOrDash(attemptID) + "\n" + payload
}

func parseMember(m string) (Item, error) {
	nl := strings.IndexByte(m, '\n')
	if nl < 0 {
		return Item{}, errors.New("malformed feature queue entry")
	}
	head := strings.Fields(m[:nl])
	if len(head) != 3 {
		return Item{}, errors.New("malformed feature queue entry header")
	}
	attempt := head[2]
	if attempt == "-" {
		attempt = ""
	}
	return Item{ID: head[0], BookingID: head[1], AttemptID: attempt, Payload: m[nl+1:], Member: m}, nil
}

// (a script is not transactional: when the push fails the index count is undone, or a ghost count would
// make every sweep defer to an item that does not exist)
// luaPrelude: every script validates the TYPE of every key it touches BEFORE any write and fails with
// WRONGTYPE otherwise, so an error can never come after the source entry was already removed (the only
// encrypted copy of a paid ticket's numbers). Scripts then write the destination first and remove the
// source last, so nothing fallible sits between "removed" and "stored".
const luaPrelude = `
local function need(k, t)
  local x = redis.call('TYPE', k)['ok']
  return x == 'none' or x == t
end
-- num is nil for a value that is not a number (a corrupt counter): callers decide, nothing errors
local function num(v)
  if v == false or v == nil then return 0 end
  return tonumber(v)
end
-- idxadd moves a counter without ever raising on a non-integer value (it is overwritten)
local function idxadd(k, f, d)
  local cur = num(redis.call('HGET', k, f))
  if cur == nil then cur = 0 end
  local n = cur + d
  if n <= 0 then redis.call('HDEL', k, f) else redis.call('HSET', k, f, n) end
end
`

var enqueueScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'list') and need(KEYS[2], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
redis.call('LPUSH', KEYS[1], ARGV[1])
idxadd(KEYS[2], ARGV[2], 1)
return 1`)

// Enqueue durably adds an item. Never returns before the entry and its index are
// both written (one script, atomic).
func (q *Queue) Enqueue(ctx context.Context, bookingID, attemptID, payload string) error {
	if bookingID == "" {
		return errors.New("feature queue: bookingId is required")
	}
	m := member(uuid.NewString(), bookingID, attemptID, payload)
	return enqueueScript.Run(ctx, q.rdb, []string{q.queueKey(), q.indexKey()}, m, indexField(bookingID, attemptID)).Err()
}

var claimScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'list') and need(KEYS[2], 'zset') and need(KEYS[3], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local m = redis.call('LINDEX', KEYS[1], -1)
if not m then return false end
local id = string.match(m, '^(%S+) ')
redis.call('ZADD', KEYS[2], ARGV[2], m)
redis.call('HSET', KEYS[3], id, ARGV[1])
redis.call('RPOP', KEYS[1])
return m`)

// Claim takes the oldest queued item under a fresh lease token, or (nil, nil) when
// the queue is empty. The claim lasts lease; Heartbeat extends it.
func (q *Queue) Claim(ctx context.Context, now time.Time, lease time.Duration) (*Item, error) {
	token := uuid.NewString()
	deadline := time.Unix(now.Add(lease).Unix(), 0)
	res, err := claimScript.Run(ctx, q.rdb, []string{q.queueKey(), q.processingKey(), q.leasesKey()}, token, deadline.Unix()).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err // an error is never an empty queue
	}
	if errors.Is(err, redis.Nil) || res == nil {
		return nil, nil
	}
	m, ok := res.(string)
	if !ok {
		return nil, nil
	}
	it, perr := parseMember(m)
	if perr != nil {
		// unreadable: leave it claimed; reclaim moves it on and the budget dead-letters it
		return nil, perr
	}
	it.Token = token
	it.Deadline = deadline
	if n, e := q.rdb.HGet(ctx, q.attemptsKey(), it.ID).Int(); e == nil {
		it.Attempts = n
	}
	return &it, nil
}

var heartbeatScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'zset') and need(KEYS[2], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local id = string.match(ARGV[1], '^(%S+) ')
if redis.call('HGET', KEYS[2], id) ~= ARGV[2] then return 0 end
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
return 1`)

// Heartbeat extends the claim; false means the lease is no longer this worker's
// (it expired and was reclaimed): the worker must stop acting on the item.
func (q *Queue) Heartbeat(ctx context.Context, it *Item, now time.Time, lease time.Duration) (bool, error) {
	deadline := time.Unix(now.Add(lease).Unix(), 0)
	got, err := heartbeatScript.Run(ctx, q.rdb, []string{q.processingKey(), q.leasesKey()}, it.Member, it.Token, deadline.Unix()).Int()
	if err == nil && got == 1 {
		it.Deadline = deadline
	}
	return got == 1, err
}

var ackScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'zset') and need(KEYS[2], 'hash') and need(KEYS[3], 'hash') and need(KEYS[4], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local id = string.match(ARGV[1], '^(%S+) ')
if redis.call('HGET', KEYS[2], id) ~= ARGV[2] then return 0 end
idxadd(KEYS[4], ARGV[3], -1)
redis.call('HDEL', KEYS[3], id)
redis.call('HDEL', KEYS[2], id)
redis.call('ZREM', KEYS[1], ARGV[1])
return 1`)

// Ack removes a claimed item: ONLY with the claim's own lease token (false = the
// claim was lost and reclaimed; the item lives on for its new owner). Call it after
// zinc committed the outcome.
func (q *Queue) Ack(ctx context.Context, it *Item) (bool, error) {
	got, err := ackScript.Run(ctx, q.rdb, []string{q.processingKey(), q.leasesKey(), q.attemptsKey(), q.indexKey()},
		it.Member, it.Token, indexField(it.BookingID, it.AttemptID)).Int()
	return got == 1, err
}

// NackResult is what Nack did with the item
type NackResult int

const (
	// NackLost: the lease token no longer matched; nothing changed
	NackLost NackResult = iota
	// NackRequeued: the item is back on the queue for a later pass
	NackRequeued
	// NackDeadLettered: the retry budget is spent; the item moved to the dead-letter list
	NackDeadLettered
)

var nackScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'list') and need(KEYS[2], 'zset') and need(KEYS[3], 'hash') and need(KEYS[4], 'hash') and need(KEYS[5], 'list') and need(KEYS[6], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local id = string.match(ARGV[1], '^(%S+) ')
if redis.call('HGET', KEYS[3], id) ~= ARGV[2] then return 0 end
-- everything is computed and validated first; ARGV[6], when set, is the ENRICHED entry that replaces the claimed one
local m = ARGV[1]
if ARGV[6] ~= '' then m = ARGV[6] end
local dead = false
local n = 0
if ARGV[3] == '1' then
  n = num(redis.call('HGET', KEYS[4], id))
  if n == nil then
    dead = true -- a non-numeric retry count: dead-letter it, never lose it
  else
    n = n + 1
    if tonumber(ARGV[4]) > 0 and n >= tonumber(ARGV[4]) then dead = true end
  end
end
if dead then
  redis.call('LPUSH', KEYS[5], m)      -- destination first
  redis.call('HDEL', KEYS[4], id)
  idxadd(KEYS[6], ARGV[5], -1)
  redis.call('HDEL', KEYS[3], id)      -- source last
  redis.call('ZREM', KEYS[2], ARGV[1])
  return 2
end
redis.call('LPUSH', KEYS[1], m)
if ARGV[3] == '1' then redis.call('HSET', KEYS[4], id, n) end
redis.call('HDEL', KEYS[3], id)
redis.call('ZREM', KEYS[2], ARGV[1])
return 1`)

// Nack hands a claimed item back after a pass that did not finish it. With
// countAttempt it spends one attempt of the budget (budget <= 0 = unlimited) and
// dead-letters the item when that was the last one; a pass that merely waits (a
// grace window) passes false and costs nothing. Needs the claim's lease token.
func (q *Queue) Nack(ctx context.Context, it *Item, countAttempt bool, budget int) (NackResult, error) {
	return q.NackWith(ctx, it, countAttempt, budget, "")
}

// NackWith is Nack that stores payload (when not empty) as the item's payload in the same step: what a
// worker learned about the item (ticket numbers found by a scan) rides into the requeued entry or the
// dead letter even when an earlier payload update failed.
func (q *Queue) NackWith(ctx context.Context, it *Item, countAttempt bool, budget int, payload string) (NackResult, error) {
	enriched := ""
	if payload != "" {
		enriched = member(it.ID, it.BookingID, it.AttemptID, payload)
	}
	count := "0"
	if countAttempt {
		count = "1"
	}
	got, err := nackScript.Run(ctx, q.rdb, []string{q.queueKey(), q.processingKey(), q.leasesKey(), q.attemptsKey(), q.DeadKey(), q.indexKey()},
		it.Member, it.Token, count, budget, indexField(it.BookingID, it.AttemptID), enriched).Int()
	if err != nil {
		return NackLost, err
	}
	switch got {
	case 1:
		return NackRequeued, nil
	case 2:
		return NackDeadLettered, nil
	}
	return NackLost, nil
}

var reclaimScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'list') and need(KEYS[2], 'zset') and need(KEYS[3], 'hash') and need(KEYS[4], 'hash') and need(KEYS[5], 'list') and need(KEYS[6], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1], 'LIMIT', 0, ARGV[3])
local dead = {}
for _, m in ipairs(expired) do
  local id, b, a = string.match(m, '^(%S+) (%S+) (%S+)\n')
  local n = 1
  local isDead = false
  if id then
    n = num(redis.call('HGET', KEYS[4], id))
    if n == nil then isDead = true else n = n + 1 end
  end
  if not isDead and tonumber(ARGV[2]) > 0 and n >= tonumber(ARGV[2]) then isDead = true end
  if isDead then
    redis.call('LPUSH', KEYS[5], m)    -- destination first
    if id then redis.call('HDEL', KEYS[4], id) end
    if b then idxadd(KEYS[6], b .. '|' .. a, -1) end
    dead[#dead + 1] = m
  else
    redis.call('LPUSH', KEYS[1], m)
    if id then redis.call('HSET', KEYS[4], id, n) end
  end
  if id then redis.call('HDEL', KEYS[3], id) end
  redis.call('ZREM', KEYS[2], m)       -- source last
end
return dead`)

// Reclaim returns every claim whose lease expired (a dead worker's) to the queue,
// spending one attempt each; one that spent its retry budget (budget <= 0 =
// unlimited) goes to the dead-letter list and is returned so the caller alerts.
func (q *Queue) Reclaim(ctx context.Context, now time.Time, budget, batch int) ([]Item, error) {
	if batch <= 0 {
		batch = 50
	}
	res, err := reclaimScript.Run(ctx, q.rdb, []string{q.queueKey(), q.processingKey(), q.leasesKey(), q.attemptsKey(), q.DeadKey(), q.indexKey()},
		now.Unix(), budget, batch).Result()
	if err != nil {
		return nil, err
	}
	raw, _ := res.([]any)
	var dead []Item
	for _, r := range raw {
		s, ok := r.(string)
		if !ok {
			continue
		}
		it, perr := parseMember(s)
		if perr != nil {
			dead = append(dead, Item{Member: s})
			continue
		}
		dead = append(dead, it)
	}
	return dead, nil
}

// Has reports whether an item for the booking and attempt is queued or claimed
// (a reclaimable expired claim still counts: it sits in the processing set until a
// worker reclaims it). An empty attemptID matches any attempt of the booking.
func (q *Queue) Has(ctx context.Context, bookingID, attemptID string) (bool, error) {
	if attemptID != "" {
		n, err := q.rdb.HGet(ctx, q.indexKey(), indexField(bookingID, attemptID)).Int()
		if errors.Is(err, redis.Nil) {
			return false, nil
		}
		return n > 0, err
	}
	var cursor uint64
	for {
		keys, next, err := q.rdb.HScan(ctx, q.indexKey(), cursor, bookingID+"|*", 100).Result()
		if err != nil {
			return false, err
		}
		for i := 0; i+1 < len(keys); i += 2 {
			if n, e := strconv.Atoi(keys[i+1]); e == nil && n > 0 {
				return true, nil
			}
		}
		if next == 0 {
			return false, nil
		}
		cursor = next
	}
}

// Len is the number of queued (unclaimed) items
func (q *Queue) Len(ctx context.Context) (int64, error) {
	return q.rdb.LLen(ctx, q.queueKey()).Result()
}

// Dead lists the dead-lettered items (newest first)
func (q *Queue) Dead(ctx context.Context) ([]Item, error) {
	raw, err := q.rdb.LRange(ctx, q.DeadKey(), 0, -1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]Item, 0, len(raw))
	for _, s := range raw {
		it, perr := parseMember(s)
		if perr != nil {
			it = Item{Member: s}
		}
		out = append(out, it)
	}
	return out, nil
}

func (it Item) String() string {
	return fmt.Sprintf("feature item %s booking %s attempt %s", it.ID, it.BookingID, attemptOrDash(it.AttemptID))
}

var enqueueIfAbsentScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'list') and need(KEYS[2], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local n = num(redis.call('HGET', KEYS[2], ARGV[2]))
if n ~= nil and n > 0 then return 0 end
redis.call('LPUSH', KEYS[1], ARGV[1])
idxadd(KEYS[2], ARGV[2], 1)
return 1`)

// EnqueueIfAbsent adds the item only when no item for the same booking+attempt is queued or claimed,
// check and add in one script (a weaker sweep promoting an item never races the strong item's
// owner). It reports whether it enqueued.
func (q *Queue) EnqueueIfAbsent(ctx context.Context, bookingID, attemptID, payload string) (bool, error) {
	if bookingID == "" {
		return false, errors.New("feature queue: bookingId is required")
	}
	m := member(uuid.NewString(), bookingID, attemptID, payload)
	got, err := enqueueIfAbsentScript.Run(ctx, q.rdb, []string{q.queueKey(), q.indexKey()}, m, indexField(bookingID, attemptID)).Int()
	return got == 1, err
}

var updatePayloadScript = redis.NewScript(luaPrelude + `
if not (need(KEYS[1], 'zset') and need(KEYS[2], 'hash')) then return redis.error_reply('WRONGTYPE feature queue key') end
local id = string.match(ARGV[1], '^(%S+) ')
if redis.call('HGET', KEYS[2], id) ~= ARGV[2] then return 0 end
local s = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not s then return 0 end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[1], s, ARGV[3])
return 1`)

// UpdatePayload replaces the payload of a CLAIMED item in place (same id, same lease, same
// expiry), atomically and only with the claim's lease token. A worker that discovered something
// durable about the item (ticket numbers found by a scan) stores it here, so every later retry,
// reclaim and dead-letter carries it. On success it.Member and it.Payload are the new ones; false
// means the lease is no longer this worker's. The caller serialises it with Heartbeat.
func (q *Queue) UpdatePayload(ctx context.Context, it *Item, payload string) (bool, error) {
	nm := member(it.ID, it.BookingID, it.AttemptID, payload)
	got, err := updatePayloadScript.Run(ctx, q.rdb, []string{q.processingKey(), q.leasesKey()}, it.Member, it.Token, nm).Int()
	if err != nil || got != 1 {
		return false, err
	}
	it.Member, it.Payload = nm, payload
	return true, nil
}

// Bookings lists the booking ids that have an item queued or claimed (the index holds one count per
// booking+attempt), for the bulk recovery expiry to exclude.
func (q *Queue) Bookings(ctx context.Context) ([]string, error) {
	all, err := q.rdb.HGetAll(ctx, q.indexKey()).Result()
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []string
	for f, v := range all {
		if n, e := strconv.Atoi(v); e != nil || n <= 0 {
			continue
		}
		b := f
		if i := strings.IndexByte(f, '|'); i >= 0 {
			b = f[:i]
		}
		if !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	sort.Strings(out)
	return out, nil
}

// RemoveDead deletes one dead-lettered entry (a superseded original whose enriched copy is stored).
func (q *Queue) RemoveDead(ctx context.Context, it Item) error {
	return q.rdb.LRem(ctx, q.DeadKey(), 1, it.Member).Err()
}
