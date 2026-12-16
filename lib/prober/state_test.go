package prober

import (
	"context"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// the durable hold-release list is on the non-evicting STATE cache, never on the
// cache-mode MAIN (round 4 #3); tallies and the session-dead signal stay on MAIN
func TestReleaseListLivesOnTheStateCacheNotMain(t *testing.T) {
	mainMr, stateMr := miniredis.RunT(t), miniredis.RunT(t)
	mainR := &otelredis.OtelRedis{Client: redis.NewClient(&redis.Options{Addr: mainMr.Addr()})}
	stateR := &otelredis.OtelRedis{Client: redis.NewClient(&redis.Options{Addr: stateMr.Addr()})}
	streamR := &otelredis.OtelRedis{Client: redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})}
	logger := zerolog.Nop()
	r := NewRunner(nil, nil, mainR, stateR, streamR, nil, config.ProberConfig{}, config.StreamConfig{}, "", "ps", "psm", nil, &logger)
	ctx := context.Background()
	if err := r.persistRelease(ctx, "enc"); err != nil {
		t.Fatal(err)
	}
	if got, _ := stateMr.List("ps:prober:release"); len(got) != 1 {
		t.Fatalf("the release record must be on STATE: %v", got)
	}
	if mainMr.Exists("ps:prober:release") {
		t.Fatal("the release record must not be on the evicting MAIN cache")
	}
	if got, err := r.listReleases(ctx, 10); err != nil || len(got) != 1 {
		t.Fatalf("list: %v %v", got, err)
	}
	if err := r.removeRelease(ctx, "enc"); err != nil {
		t.Fatal(err)
	}
	if got, _ := stateMr.List("ps:prober:release"); len(got) != 0 {
		t.Fatalf("removed: %v", got)
	}
}
