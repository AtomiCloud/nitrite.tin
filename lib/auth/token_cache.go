package auth

import (
	"context"
	"sync"
	"time"
)

const defaultSkew = 30 * time.Second

// SingleFlightTokenCache owns the cached token and the in-flight refresh. It
// is the one place that holds token state: concurrent callers share a single
// refresh, and a token is reused until shortly before expiry. Safe for
// concurrent use.
type SingleFlightTokenCache struct {
	skew time.Duration
	now  func() time.Time

	mu       sync.Mutex
	token    string
	expires  time.Time
	inflight *refresh
}

// refresh is one in-flight token request shared by all concurrent callers.
type refresh struct {
	done    chan struct{}
	waiters int // callers joined (guarded by mu); lets tests sync deterministically
	token   string
	err     error
}

// NewSingleFlightTokenCache builds a cache; now defaults to time.Now.
func NewSingleFlightTokenCache(skew time.Duration, now func() time.Time) *SingleFlightTokenCache {
	if now == nil {
		now = time.Now
	}
	return &SingleFlightTokenCache{skew: skew, now: now}
}

// Get returns a valid token, refreshing through source when needed.
func (c *SingleFlightTokenCache) Get(ctx context.Context, source TokenSource) (string, error) {
	c.mu.Lock()
	if c.token != "" && c.now().Before(c.expires) {
		tok := c.token
		c.mu.Unlock()
		return tok, nil
	}
	r := c.inflight
	if r == nil {
		r = &refresh{done: make(chan struct{})}
		c.inflight = r
		// detached from any single caller so one cancellation does not fail the
		// others; bounded by the HTTP client timeout.
		go func(ctx context.Context) {
			// expires_in counts from server generation, so measure from before the request
			start := c.now()
			tok, ttl, err := source.Fetch(ctx)
			c.mu.Lock()
			if err == nil {
				c.token = tok
				c.expires = start.Add(ttl - c.skew)
			}
			c.inflight = nil
			c.mu.Unlock()
			r.token, r.err = tok, err
			close(r.done)
		}(context.WithoutCancel(ctx))
	}
	r.waiters++
	c.mu.Unlock()

	select {
	case <-r.done:
		return r.token, r.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}
