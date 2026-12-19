package featureq

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newQ(t *testing.T) (*Queue, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	r := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	return New(r, ""), r
}

func TestEnqueueClaimAckRoundTrip(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	if err := q.Enqueue(ctx, "b1", "a1", `{"enc":"x\ny"}`); err != nil {
		t.Fatal(err)
	}
	// routing fields are in clear: a worker can dedupe/defer without decrypting
	if has, _ := q.Has(ctx, "b1", "a1"); !has {
		t.Fatal("queued item must be visible to Has")
	}
	it, err := q.Claim(ctx, now, time.Minute)
	if err != nil || it == nil {
		t.Fatalf("claim: %v %v", it, err)
	}
	if it.BookingID != "b1" || it.AttemptID != "a1" || it.Payload != `{"enc":"x\ny"}` {
		t.Fatalf("envelope lost data: %+v", it)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); !has {
		t.Fatal("a CLAIMED item still counts for Has (weaker sweeps defer to it)")
	}
	if ok, err := q.Ack(ctx, it); err != nil || !ok {
		t.Fatalf("ack with the lease token: %v %v", ok, err)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); has {
		t.Fatal("an acked item must not be deferred to")
	}
	if again, _ := q.Claim(ctx, now, time.Minute); again != nil {
		t.Fatal("queue must be empty after ack")
	}
}

func TestEmptyAttemptAndAnyAttemptLookup(t *testing.T) {
	q, _ := newQ(t)
	ctx := context.Background()
	_ = q.Enqueue(ctx, "b1", "", "p")
	if has, _ := q.Has(ctx, "b1", ""); !has {
		t.Fatal("booking-wide Has must see an item with no attempt id")
	}
	if has, _ := q.Has(ctx, "b2", ""); has {
		t.Fatal("another booking is not deferred to")
	}
	_ = q.Enqueue(ctx, "b3", "a9", "p")
	if has, _ := q.Has(ctx, "b3", ""); !has {
		t.Fatal("booking-wide Has matches any attempt")
	}
	if has, _ := q.Has(ctx, "b3", "a1"); has {
		t.Fatal("a different attempt is not deferred to")
	}
}

// a worker whose claim was reclaimed can never ack, nack or heartbeat the item the next worker owns
func TestAckNeedsTheLeaseToken(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "p")
	w1, _ := q.Claim(ctx, now, time.Minute)
	// w1 dies; its lease lapses and another worker reclaims
	dead, err := q.Reclaim(ctx, now.Add(2*time.Minute), 5, 10)
	if err != nil || len(dead) != 0 {
		t.Fatalf("reclaim: %v %v", dead, err)
	}
	w2, _ := q.Claim(ctx, now.Add(2*time.Minute), time.Minute)
	if w2 == nil || w2.Token == w1.Token {
		t.Fatal("the reclaimed item must be claimable under a fresh token")
	}
	if ok, _ := q.Ack(ctx, w1); ok {
		t.Fatal("a stale lease token must not ack")
	}
	if ok, _ := q.Heartbeat(ctx, w1, now, time.Minute); ok {
		t.Fatal("a stale lease token must not heartbeat")
	}
	if res, _ := q.Nack(ctx, w1, true, 5); res != NackLost {
		t.Fatalf("a stale lease token must not nack: %v", res)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); !has {
		t.Fatal("the new owner's item must survive the stale worker's calls")
	}
	if ok, _ := q.Ack(ctx, w2); !ok {
		t.Fatal("the current owner acks")
	}
}

// a crash between claim and zinc commit loses nothing
func TestCrashBetweenClaimAndCommitLosesNothing(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "p")
	if it, _ := q.Claim(ctx, now, time.Minute); it == nil {
		t.Fatal("claim")
	}
	// before the lease ends nothing is reclaimed (a live worker keeps its item)
	if dead, _ := q.Reclaim(ctx, now.Add(30*time.Second), 5, 10); len(dead) != 0 {
		t.Fatal("a live claim must not be reclaimed")
	}
	if n, _ := q.Len(ctx); n != 0 {
		t.Fatal("still claimed")
	}
	_, _ = q.Reclaim(ctx, now.Add(61*time.Second), 5, 10)
	it, _ := q.Claim(ctx, now.Add(61*time.Second), time.Minute)
	if it == nil || it.BookingID != "b1" || it.Attempts != 1 {
		t.Fatalf("the dead worker's item must come back with one attempt spent: %+v", it)
	}
}

func TestHeartbeatKeepsALiveClaim(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "p")
	it, _ := q.Claim(ctx, now, time.Minute)
	if ok, err := q.Heartbeat(ctx, it, now.Add(50*time.Second), time.Minute); !ok || err != nil {
		t.Fatalf("heartbeat: %v %v", ok, err)
	}
	// past the ORIGINAL lease but inside the extended one: not reclaimed
	if dead, _ := q.Reclaim(ctx, now.Add(90*time.Second), 5, 10); len(dead) != 0 {
		t.Fatal("a heartbeating claim is not reclaimed")
	}
	if n, _ := q.rdb.ZCard(ctx, q.processingKey()).Result(); n != 1 {
		t.Fatalf("the item must still be claimed: %d", n)
	}
}

func TestRetryBudgetDeadLettersOnReclaim(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "p")
	var deadItems []Item
	for i := 0; i < 3 && len(deadItems) == 0; i++ {
		at := now.Add(time.Duration(i+1) * 10 * time.Minute)
		if it, _ := q.Claim(ctx, at, time.Minute); it == nil {
			t.Fatal("must be claimable until dead-lettered")
		}
		deadItems, _ = q.Reclaim(ctx, at.Add(2*time.Minute), 3, 10)
	}
	if len(deadItems) != 1 || deadItems[0].BookingID != "b1" {
		t.Fatalf("after the budget the item is dead-lettered and returned for the alert: %+v", deadItems)
	}
	if n, _ := q.Len(ctx); n != 0 {
		t.Fatal("a dead-lettered item leaves the queue")
	}
	if d, _ := q.Dead(ctx); len(d) != 1 {
		t.Fatalf("dead-letter list: %+v", d)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); has {
		t.Fatal("a dead-lettered item no longer blocks the sweeps (they reach the zinc fence instead)")
	}
}

func TestNackCountsOnlyRealFailures(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "p")
	for i := 0; i < 5; i++ { // waiting out a grace costs nothing
		it, _ := q.Claim(ctx, now, time.Minute)
		if it == nil {
			t.Fatal("claim")
		}
		if res, _ := q.Nack(ctx, it, false, 2); res != NackRequeued {
			t.Fatalf("a wait must requeue: %v", res)
		}
	}
	it, _ := q.Claim(ctx, now, time.Minute)
	if it.Attempts != 0 {
		t.Fatalf("waiting spent attempts: %d", it.Attempts)
	}
	if res, _ := q.Nack(ctx, it, true, 2); res != NackRequeued {
		t.Fatalf("first failure of two: %v", res)
	}
	it, _ = q.Claim(ctx, now, time.Minute)
	if it.Attempts != 1 {
		t.Fatalf("attempts = %d", it.Attempts)
	}
	if res, _ := q.Nack(ctx, it, true, 2); res != NackDeadLettered {
		t.Fatalf("second failure of two must dead-letter: %v", res)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); has {
		t.Fatal("dead-lettered")
	}
}

func TestFIFOOrder(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "first", "a", "p")
	_ = q.Enqueue(ctx, "second", "a", "p")
	a, _ := q.Claim(ctx, now, time.Minute)
	b, _ := q.Claim(ctx, now, time.Minute)
	if a.BookingID != "first" || b.BookingID != "second" {
		t.Fatalf("order: %s %s", a.BookingID, b.BookingID)
	}
}

// a failed push must not leave a ghost index count (every sweep would defer to an item that is not there)
func TestFailedEnqueueLeavesNoGhostIndex(t *testing.T) {
	q, r := newQ(t)
	ctx := context.Background()
	r.Set(ctx, "recover-feature", "not-a-list", 0) // the push fails
	if err := q.Enqueue(ctx, "b1", "a1", "p"); err == nil {
		t.Fatal("the push must fail")
	}
	if ok, err := q.EnqueueIfAbsent(ctx, "b1", "a1", "p"); err == nil || ok {
		t.Fatalf("the push must fail: %v %v", ok, err)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); has {
		t.Fatal("no item was queued: Has must be false")
	}
	if ids, _ := q.Bookings(ctx); len(ids) != 0 {
		t.Fatalf("no ghost booking: %v", ids)
	}
}

// the claim deadline is the persisted Redis score, computed before the call; a heartbeat moves both
func TestClaimDeadlineMatchesRedis(t *testing.T) {
	q, r := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "p")
	it, _ := q.Claim(ctx, now, 90*time.Second)
	score, _ := r.ZScore(ctx, "recover-feature:processing", it.Member).Result()
	if int64(score) != it.Deadline.Unix() || it.Deadline.After(now.Add(90*time.Second)) {
		t.Fatalf("deadline %v vs redis %v", it.Deadline, score)
	}
	later := now.Add(30 * time.Second)
	if ok, _ := q.Heartbeat(ctx, it, later, 90*time.Second); !ok {
		t.Fatal("heartbeat")
	}
	score, _ = r.ZScore(ctx, "recover-feature:processing", it.Member).Result()
	if int64(score) != it.Deadline.Unix() || it.Deadline.Unix() < later.Add(90*time.Second).Unix()-1 {
		t.Fatalf("deadline %v vs redis %v", it.Deadline, score)
	}
}

func TestUpdatePayloadKeepsTheLeaseAndNeedsTheToken(t *testing.T) {
	q, _ := newQ(t)
	ctx, now := context.Background(), time.Now()
	_ = q.Enqueue(ctx, "b1", "a1", "old")
	it, _ := q.Claim(ctx, now, time.Minute)
	stale := *it
	stale.Token = "someone-else"
	if ok, _ := q.UpdatePayload(ctx, &stale, "x"); ok {
		t.Fatal("a wrong token must not update")
	}
	if ok, err := q.UpdatePayload(ctx, it, "new"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, _ := q.Heartbeat(ctx, it, now, time.Minute); !ok {
		t.Fatal("the lease survives a payload update")
	}
	if res, _ := q.Nack(ctx, it, false, 3); res != NackRequeued {
		t.Fatal(res)
	}
	again, _ := q.Claim(ctx, now, time.Minute)
	if again == nil || again.Payload != "new" || again.ID != it.ID {
		t.Fatalf("%+v", again)
	}
}

// a WRONGTYPE on ANY destination key must remove nothing: the entry (the only encrypted copy of a paid
// ticket's numbers) stays exactly where it was and the index is untouched
func TestWrongTypeNeverErasesTheSourceEntry(t *testing.T) {
	ctx := context.Background()
	for _, broken := range []string{"recover-feature:processing", "recover-feature:leases"} {
		q, r := newQ(t)
		_ = q.Enqueue(ctx, "b1", "a1", "secret-numbers")
		r.Set(ctx, broken, "x", 0)
		if it, err := q.Claim(ctx, time.Now(), time.Minute); err == nil || it != nil {
			t.Fatalf("%s: claim must fail: %v %v", broken, it, err)
		}
		if n, _ := q.Len(ctx); n != 1 {
			t.Fatalf("%s: the queued entry must survive a failed claim: %d", broken, n)
		}
		if has, _ := q.Has(ctx, "b1", "a1"); !has {
			t.Fatalf("%s: index must survive", broken)
		}
	}
	// a claimed entry survives a failed nack (dead-letter key broken) and a failed ack (attempts broken)
	q, r := newQ(t)
	_ = q.Enqueue(ctx, "b1", "a1", "secret-numbers")
	it, err := q.Claim(ctx, time.Now(), time.Minute)
	if err != nil || it == nil {
		t.Fatal(err)
	}
	r.Set(ctx, "recover-feature:dead", "x", 0)
	if _, err := q.Nack(ctx, it, true, 1); err == nil { // budget 1 => dead-letter
		t.Fatal("nack must fail")
	}
	if n, _ := r.ZCard(ctx, "recover-feature:processing").Result(); n != 1 {
		t.Fatalf("the claimed entry must stay in processing: %d", n)
	}
	r.Set(ctx, "recover-feature:attempts", "x", 0)
	if ok, err := q.Ack(ctx, it); err == nil || ok {
		t.Fatalf("ack must fail: %v %v", ok, err)
	}
	if n, _ := r.ZCard(ctx, "recover-feature:processing").Result(); n != 1 {
		t.Fatalf("the claimed entry must stay after a failed ack: %d", n)
	}
	if has, _ := q.Has(ctx, "b1", "a1"); !has {
		t.Fatal("index must survive")
	}
	// reclaim with a broken dead-letter key removes nothing
	q2, r2 := newQ(t)
	_ = q2.Enqueue(ctx, "b2", "a2", "secret-numbers")
	_, _ = q2.Claim(ctx, time.Now().Add(-time.Hour), time.Second)
	r2.Set(ctx, "recover-feature:dead", "x", 0)
	if _, err := q2.Reclaim(ctx, time.Now(), 1, 10); err == nil {
		t.Fatal("reclaim must fail")
	}
	if n, _ := r2.ZCard(ctx, "recover-feature:processing").Result(); n != 1 {
		t.Fatalf("the expired claim must stay: %d", n)
	}
}

// command errors INSIDE correctly typed keys (a non-integer counter) never lose an entry: the claim is
// removed only after the destination write, and a corrupt retry count dead-letters the entry
func TestCorruptCountersNeverLoseAnEntry(t *testing.T) {
	ctx := context.Background()
	// nack with a non-integer retry count -> dead letter (with the enriched payload), claim removed last
	q, r := newQ(t)
	_ = q.Enqueue(ctx, "b1", "a1", "old")
	it, _ := q.Claim(ctx, time.Now(), time.Minute)
	r.HSet(ctx, "recover-feature:attempts", it.ID, "not-a-number")
	r.HSet(ctx, "recover-feature:index", "b1|a1", "garbage")
	res, err := q.NackWith(ctx, it, true, 5, "enriched")
	if err != nil || res != NackDeadLettered {
		t.Fatalf("a corrupt count dead-letters: %v %v", res, err)
	}
	dead, _ := q.Dead(ctx)
	if len(dead) != 1 || dead[0].Payload != "enriched" {
		t.Fatalf("the dead letter carries the enriched payload: %+v", dead)
	}
	if n, _ := r.ZCard(ctx, "recover-feature:processing").Result(); n != 0 {
		t.Fatalf("the claim is removed (after the push): %d", n)
	}
	// a normal requeue also carries the enriched payload
	q, _ = newQ(t)
	_ = q.Enqueue(ctx, "b1", "a1", "old")
	it, _ = q.Claim(ctx, time.Now(), time.Minute)
	if res, err := q.NackWith(ctx, it, true, 5, "enriched"); err != nil || res != NackRequeued {
		t.Fatal(res, err)
	}
	again, _ := q.Claim(ctx, time.Now(), time.Minute)
	if again == nil || again.Payload != "enriched" || again.Attempts != 1 {
		t.Fatalf("%+v", again)
	}
	// reclaim with a corrupt count dead-letters, never errors mid-way
	q, r = newQ(t)
	_ = q.Enqueue(ctx, "b2", "a2", "secret")
	it, _ = q.Claim(ctx, time.Now().Add(-time.Hour), time.Second)
	r.HSet(ctx, "recover-feature:attempts", it.ID, "x")
	dead2, err := q.Reclaim(ctx, time.Now(), 5, 10)
	if err != nil || len(dead2) != 1 {
		t.Fatalf("%v %v", dead2, err)
	}
	if d, _ := q.Dead(ctx); len(d) != 1 || d[0].Payload != "secret" {
		t.Fatalf("%+v", d)
	}
	// ack and enqueue over a corrupt index never raise
	q, r = newQ(t)
	r.HSet(ctx, "recover-feature:index", "b3|a3", "garbage")
	if err := q.Enqueue(ctx, "b3", "a3", "p"); err != nil {
		t.Fatalf("enqueue over a corrupt index: %v", err)
	}
	it, _ = q.Claim(ctx, time.Now(), time.Minute)
	r.HSet(ctx, "recover-feature:index", "b3|a3", "garbage")
	if ok, err := q.Ack(ctx, it); err != nil || !ok {
		t.Fatalf("ack over a corrupt index: %v %v", ok, err)
	}
}
