package attempt

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func rdb(t *testing.T) *redis.Client {
	mr := miniredis.RunT(t)
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

// MarkBooked on a store whose current pointer is missing restores it, so a
// reconstructed recovery item still finds the attempt
func TestMarkBookedRestoresCurrentPointerWhenAbsent(t *testing.T) {
	r := rdb(t)
	ctx := context.Background()
	if err := MarkBooked(ctx, r, "b1", "a1", "KTMB-1"); err != nil {
		t.Fatal(err)
	}
	rec, ok, err := Get(ctx, r, "b1", "")
	if err != nil || !ok || rec.AttemptId != "a1" || rec.KtmbBookingNo != "KTMB-1" {
		t.Fatalf("rec=%+v ok=%v err=%v", rec, ok, err)
	}
}

// ...but never overrides a newer current attempt
func TestMarkBookedKeepsNewerCurrentPointer(t *testing.T) {
	r := rdb(t)
	ctx := context.Background()
	_ = Save(ctx, r, "b1", "a1", "h1", time.Now())
	_ = Save(ctx, r, "b1", "a2", "h2", time.Now())
	_ = MarkBooked(ctx, r, "b1", "a1", "KTMB-1")
	if rec, _, _ := Get(ctx, r, "b1", ""); rec.AttemptId != "a2" {
		t.Fatalf("current must stay a2, got %q", rec.AttemptId)
	}
}

func TestMarkUncertainRoundTrips(t *testing.T) {
	r := rdb(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 14, 1, 2, 3, 0, time.UTC)
	if err := MarkUncertain(ctx, r, "b1", "a1", at); err != nil {
		t.Fatal(err)
	}
	rec, ok, _ := Get(ctx, r, "b1", "")
	if !ok || !rec.Uncertain || !rec.UncertainAt.Equal(at) {
		t.Fatalf("rec=%+v", rec)
	}
}
