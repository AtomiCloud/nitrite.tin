//go:build integration

package otelredis

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/shutdown"
	"github.com/alicebob/miniredis/v2"
	"go.opentelemetry.io/otel"
)

func TestPoppedMessageFinishesDuringDrainAfterSignal(t *testing.T) {
	// Arrange
	mr := miniredis.RunT(t)
	rdb, err := Connect(config.CacheConfig{Endpoints: map[int]string{0: mr.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	tracer := otel.Tracer("test")
	if _, err := rdb.QueuePush(context.Background(), tracer, "q", "hello"); err != nil {
		t.Fatal(err)
	}
	sigCtx, signal := context.WithCancel(context.Background())
	var handlerCtxErrAfterSignal error = context.Canceled

	work := func(ctx context.Context) error {
		return rdb.QueuePop(ctx, tracer, "q", func(hctx context.Context, _ json.RawMessage) error {
			signal() // SIGTERM arrives while the message is being processed
			<-ctx.Done()
			time.Sleep(20 * time.Millisecond)
			handlerCtxErrAfterSignal = hctx.Err()
			return nil
		})
	}

	// Act
	err = shutdown.Run(sigCtx, time.Second, &shutdown.Registry{}, work)

	// Assert
	if err != nil {
		t.Fatalf("expected orderly drain, got %v", err)
	}
	if handlerCtxErrAfterSignal != nil {
		t.Fatalf("the in-flight handler context was cancelled by the signal: %v", handlerCtxErrAfterSignal)
	}
}
