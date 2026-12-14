package ktmb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestWarmPoolStopsWhenTheCommandContextIsCancelled(t *testing.T) {
	// Arrange
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()
	logger := zerolog.Nop()
	ctx, cancel := context.WithCancel(context.Background())
	k := New(ctx, srv.URL, srv.URL, "sig", &logger, nil, WarmConfig{PoolSize: 1, IntervalMs: 10, DnsRefreshMs: 10})
	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if hits.Load() < 3 {
		t.Fatal("the warm pool never started")
	}

	// Act: termination begins
	cancel()

	// Assert: every pool goroutine exits, and no more HEADs are sent
	select {
	case <-k.WarmStopped():
	case <-time.After(2 * time.Second):
		t.Fatal("warm pool / DNS loops still running after the command context was cancelled")
	}
	after := hits.Load()
	time.Sleep(60 * time.Millisecond)
	if hits.Load() != after {
		t.Fatalf("warm HEADs continued after cancellation: %d -> %d", after, hits.Load())
	}
}

func TestWarmStoppedIsClosedWhenNoPoolWasStarted(t *testing.T) {
	// Arrange
	logger := zerolog.Nop()
	k := New(context.Background(), "http://a.local", "http://b.local", "sig", &logger, nil, WarmConfig{})

	// Act / Assert
	select {
	case <-k.WarmStopped():
	default:
		t.Fatal("no pool: WarmStopped must already be closed")
	}
}

func TestProxyEntriesMatchTheTransportSplit(t *testing.T) {
	// Arrange / Act
	got := ProxyEntries(" http://a:1 ;; http://b:2;")

	// Assert
	if len(got) != 2 || got[0] != "http://a:1" || got[1] != "http://b:2" {
		t.Fatalf("entries = %q", got)
	}
}
