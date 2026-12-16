package payintent

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func rdb(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

// the marker is per attempt: another attempt's Pay, begun or cleaned, never shows up in this one
func TestMarkerIsPerAttempt(t *testing.T) {
	r, ctx := rdb(t), context.Background()
	t1 := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	t2 := time.Now().UTC().Truncate(time.Second)
	if err := Begin(ctx, r, DefaultQueue, "m1", "b", "A1", t1, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := At(ctx, r, "b", "A2"); ok {
		t.Fatal("A2 has no Pay: A1's marker must not read as A2's")
	}
	if err := Begin(ctx, r, DefaultQueue, "m2", "b", "A2", t2, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := Clean(ctx, r, DefaultQueue, "m1", "b", "A1", t1); err != nil { // late cleanup of the OLDER attempt
		t.Fatal(err)
	}
	if got, ok, _ := At(ctx, r, "b", "A2"); !ok || !got.Equal(t2) {
		t.Fatalf("a late cleanup of A1 must never delete A2's marker: %v %v", got, ok)
	}
	if _, ok, _ := At(ctx, r, "b", "A1"); ok {
		t.Fatal("A1's own marker is cleaned")
	}
}

// a late cleanup of an older Pay of the SAME attempt (or a wallet booking) must not
// delete the marker a newer Pay has since written
func TestCleanOnlyDeletesTheMarkerItWrote(t *testing.T) {
	for _, attempt := range []string{"A", ""} {
		r, ctx := rdb(t), context.Background()
		old := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
		newer := time.Now().UTC().Truncate(time.Second)
		_ = Begin(ctx, r, DefaultQueue, "m-old", "b", attempt, old, time.Minute)
		_ = Begin(ctx, r, DefaultQueue, "m-new", "b", attempt, newer, time.Minute) // a later Pay overwrote the marker
		if err := Clean(ctx, r, DefaultQueue, "m-old", "b", attempt, old); err != nil {
			t.Fatal(err)
		}
		if got, ok, _ := At(ctx, r, "b", attempt); !ok || !got.Equal(newer) {
			t.Fatalf("attempt %q: the newer Pay's marker must survive: %v %v", attempt, got, ok)
		}
		if n, _ := r.ZCard(ctx, DefaultQueue).Result(); n != 1 {
			t.Fatalf("attempt %q: only the old member goes: %d left", attempt, n)
		}
		if err := Clean(ctx, r, DefaultQueue, "m-new", "b", attempt, newer); err != nil {
			t.Fatal(err)
		}
		if _, ok, _ := At(ctx, r, "b", attempt); ok {
			t.Fatalf("attempt %q: a Pay cleans its own marker", attempt)
		}
	}
}

func TestSetIfAbsentKeepsTheFirstSightingPerAttempt(t *testing.T) {
	r, ctx := rdb(t), context.Background()
	first := time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Second)
	got, _ := SetIfAbsent(ctx, r, "b", "A", first)
	again, _ := SetIfAbsent(ctx, r, "b", "A", time.Now())
	other, _ := SetIfAbsent(ctx, r, "b", "B", time.Now().UTC().Truncate(time.Second))
	if !got.Equal(first) || !again.Equal(first) || other.Equal(first) {
		t.Fatalf("first=%v again=%v other=%v", got, again, other)
	}
}
