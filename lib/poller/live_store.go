package poller

import (
	"context"
	"errors"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/redis/go-redis/v9"
)

// LiveStore is the polling policy's view of LIVE coordination state. The
// poller depends on this interface; key syntax and commands belong to the adapter.
type LiveStore interface {
	// ClaimGeneration reports whether the target set identified by signature
	// may be spawned now; a claim lasts ttl. namespace prefixes the claim key.
	ClaimGeneration(ctx context.Context, namespace, signature string, ttl time.Duration) (bool, error)
	// ReadBoost returns the raw release-boost document stored at key; found is
	// false when nothing is stored.
	ReadBoost(ctx context.Context, key string) (raw string, found bool, err error)
}

// RedisLiveStore implements LiveStore on the LIVE Redis.
type RedisLiveStore struct {
	client *otelredis.OtelRedis
}

// NewRedisLiveStore wraps the LIVE Redis client.
func NewRedisLiveStore(client *otelredis.OtelRedis) *RedisLiveStore {
	return &RedisLiveStore{client: client}
}

func (r *RedisLiveStore) ClaimGeneration(ctx context.Context, namespace, signature string, ttl time.Duration) (bool, error) {
	return r.client.SetNX(ctx, namespace+":"+signature, 1, ttl).Result()
}

func (r *RedisLiveStore) ReadBoost(ctx context.Context, key string) (string, bool, error) {
	raw, err := r.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return raw, true, nil
}
