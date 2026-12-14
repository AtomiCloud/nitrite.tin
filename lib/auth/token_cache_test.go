package auth

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeSource struct {
	calls   int32
	release chan struct{}
	token   string
	ttl     time.Duration
	err     error
}

func (f *fakeSource) Fetch(context.Context) (string, time.Duration, error) {
	atomic.AddInt32(&f.calls, 1)
	if f.release != nil {
		<-f.release
	}
	return f.token, f.ttl, f.err
}

func TestCacheSharesOneRefreshAcrossConcurrentCallers(t *testing.T) {
	// Arrange
	src := &fakeSource{release: make(chan struct{}), token: "tok", ttl: time.Hour}
	cache := NewSingleFlightTokenCache(30*time.Second, nil)
	const callers = 12
	var wg sync.WaitGroup
	results := make(chan string, callers)

	// Act
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := cache.Get(context.Background(), src)
			if err != nil {
				tok = "err"
			}
			results <- tok
		}()
	}
	for {
		cache.mu.Lock()
		w := 0
		if cache.inflight != nil {
			w = cache.inflight.waiters
		}
		cache.mu.Unlock()
		if w >= callers {
			break
		}
		runtime.Gosched()
	}
	close(src.release)
	wg.Wait()
	close(results)

	// Assert
	for tok := range results {
		if tok != "tok" {
			t.Fatalf("got %q", tok)
		}
	}
	if atomic.LoadInt32(&src.calls) != 1 {
		t.Fatalf("calls = %d, want 1", src.calls)
	}
}

func TestCacheReusesUntilSkewBeforeExpiryThenRefreshes(t *testing.T) {
	// Arrange
	src := &fakeSource{token: "tok", ttl: 100 * time.Second}
	now := time.Now()
	cache := NewSingleFlightTokenCache(30*time.Second, func() time.Time { return now })

	// Act
	_, _ = cache.Get(context.Background(), src)
	_, _ = cache.Get(context.Background(), src)
	reused := atomic.LoadInt32(&src.calls)
	now = now.Add(71 * time.Second) // inside the 30 s skew of a 100 s token
	_, _ = cache.Get(context.Background(), src)

	// Assert
	if reused != 1 {
		t.Fatalf("calls before expiry = %d, want 1", reused)
	}
	if atomic.LoadInt32(&src.calls) != 2 {
		t.Fatalf("calls after skew = %d, want 2", src.calls)
	}
}

func TestCacheDoesNotStoreFailures(t *testing.T) {
	// Arrange
	boom := errors.New("down")
	src := &fakeSource{err: boom}
	cache := NewSingleFlightTokenCache(time.Second, nil)

	// Act
	_, first := cache.Get(context.Background(), src)
	src.err, src.token, src.ttl = nil, "ok", time.Hour
	tok, second := cache.Get(context.Background(), src)

	// Assert
	if !errors.Is(first, boom) {
		t.Fatalf("first = %v", first)
	}
	if second != nil || tok != "ok" {
		t.Fatalf("second = %q %v", tok, second)
	}
}
