package otelredis

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
)

func claimRedis(t *testing.T) (OtelRedis, *miniredis.Miniredis) {
	mr := miniredis.RunT(t)
	return OtelRedis{Client: redis.NewClient(&redis.Options{Addr: mr.Addr()})}, mr
}

func push(t *testing.T, r OtelRedis, queue string, msg any) {
	t.Helper()
	if _, err := r.QueuePush(context.Background(), otel.Tracer("t"), queue, msg); err != nil {
		t.Fatal(err)
	}
}

// the job sits in the processing list while it is handled, and is gone after success
func TestQueueClaimHoldsTheJobWhileHandlingAndRemovesItOnSuccess(t *testing.T) {
	r, mr := claimRedis(t)
	push(t, r, "q", map[string]string{"id": "1"})
	var during int
	err := r.QueueClaim(context.Background(), otel.Tracer("t"), "q", "q:processing", func(_ context.Context, m json.RawMessage) error {
		l, _ := mr.List("q:processing")
		during = len(l)
		return nil
	})
	if err != nil || during != 1 {
		t.Fatalf("err=%v during=%d", err, during)
	}
	if l, _ := mr.List("q:processing"); len(l) != 0 {
		t.Fatalf("handled: processing must be empty: %v", l)
	}
	if l, _ := mr.List("q"); len(l) != 0 {
		t.Fatalf("handled: queue must be empty: %v", l)
	}
}

// a handler failure puts the job back instead of losing it
func TestQueueClaimRequeuesOnHandlerError(t *testing.T) {
	r, mr := claimRedis(t)
	push(t, r, "q", map[string]string{"id": "1"})
	boom := errors.New("boom")
	if err := r.QueueClaim(context.Background(), otel.Tracer("t"), "q", "q:processing", func(context.Context, json.RawMessage) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("err=%v", err)
	}
	if q, _ := mr.List("q"); len(q) != 1 {
		t.Fatalf("the job must be back on the queue: %v", q)
	}
	if p, _ := mr.List("q:processing"); len(p) != 0 {
		t.Fatalf("and not stuck in processing: %v", p)
	}
}

// a process that dies mid-job leaves it in processing; QueueRecover returns it
func TestQueueRecoverReturnsJobsLeftByADeadProcess(t *testing.T) {
	r, mr := claimRedis(t)
	push(t, r, "q", map[string]string{"id": "1"})
	push(t, r, "q", map[string]string{"id": "2"})
	// claim both and "die" without settling
	for i := 0; i < 2; i++ {
		if _, err := r.BLMove(context.Background(), "q", "q:processing", "RIGHT", "LEFT", 0).Result(); err != nil {
			t.Fatal(err)
		}
	}
	n, err := r.QueueRecover(context.Background(), "q", "q:processing")
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if q, _ := mr.List("q"); len(q) != 2 {
		t.Fatalf("both jobs back on the queue: %v", q)
	}
	if p, _ := mr.List("q:processing"); len(p) != 0 {
		t.Fatalf("processing empty: %v", p)
	}
}

// an unreadable message is dropped, not retried forever
func TestQueueClaimDropsPoisonMessages(t *testing.T) {
	r, mr := claimRedis(t)
	if err := r.LPush(context.Background(), "q", "not-json").Err(); err != nil {
		t.Fatal(err)
	}
	err := r.QueueClaim(context.Background(), otel.Tracer("t"), "q", "q:processing", func(context.Context, json.RawMessage) error { return nil })
	if err == nil {
		t.Fatal("a poison message is reported")
	}
	if q, _ := mr.List("q"); len(q) != 0 {
		t.Fatalf("not requeued: %v", q)
	}
	if p, _ := mr.List("q:processing"); len(p) != 0 {
		t.Fatalf("not left in processing: %v", p)
	}
}
