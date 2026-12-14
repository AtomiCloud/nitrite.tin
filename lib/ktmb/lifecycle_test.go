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

func TestDelimiterOnlyProxyDoesNotPanicAndGoesDirect(t *testing.T) {
	for _, raw := range []string{"", "  ", ";", " ; ;"} {
		// Arrange
		proxy := raw
		client := newHTTPClient(&proxy, nil, 0)
		tr := client.Transport.(*http.Transport)
		req, _ := http.NewRequest(http.MethodGet, "http://ktmb-fixture.local", nil)

		// Act: this used to panic (rand.Intn(0)) on the first request
		var got interface{}
		func() {
			defer func() { got = recover() }()
			if tr.Proxy != nil {
				_, _ = tr.Proxy(req)
			}
		}()

		// Assert
		if got != nil {
			t.Fatalf("proxy %q: selector panicked: %v", raw, got)
		}
		if tr.Proxy != nil {
			t.Fatalf("proxy %q has no entries: no selector may be installed", raw)
		}
	}
}

func TestProxySelectorStillPicksFromRealEntries(t *testing.T) {
	// Arrange
	proxy := "http://localhost:3128;http://localhost:3129"
	tr := newHTTPClient(&proxy, nil, 0).Transport.(*http.Transport)
	req, _ := http.NewRequest(http.MethodGet, "http://ktmb-fixture.local", nil)

	// Act
	u, err := tr.Proxy(req)

	// Assert
	if err != nil || (u.Host != "localhost:3128" && u.Host != "localhost:3129") {
		t.Fatalf("got %v %v", u, err)
	}
}
