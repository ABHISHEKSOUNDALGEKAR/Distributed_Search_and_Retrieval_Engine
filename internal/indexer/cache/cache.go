// Package cache provides a thin Redis-backed cache in front of each
// shard's Search RPC, so repeated/popular queries skip re-scanning the
// inverted index entirely.
package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// ResultCache wraps a Redis client with typed get/set for search
// results.
type ResultCache struct {
	client *redis.Client
	ttl    time.Duration
	prefix string
}

// New creates a ResultCache. addr is "host:port"; prefix namespaces keys
// per shard so multiple shards can safely share one Redis instance.
func New(addr, prefix string, ttl time.Duration) *ResultCache {
	client := redis.NewClient(&redis.Options{Addr: addr})
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &ResultCache{client: client, ttl: ttl, prefix: prefix}
}

// Ping verifies connectivity, used at startup to fail fast/log clearly.
func (c *ResultCache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

// Close releases the underlying connection pool.
func (c *ResultCache) Close() error {
	return c.client.Close()
}

func (c *ResultCache) key(query string, topK int32) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d", query, topK)))
	return c.prefix + ":q:" + hex.EncodeToString(sum[:])
}

// Get returns a cached, previously-marshaled value for (query, topK) if
// present and unexpired.
func (c *ResultCache) Get(ctx context.Context, query string, topK int32, out interface{}) (bool, error) {
	raw, err := c.client.Get(ctx, c.key(query, topK)).Bytes()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return false, err
	}
	return true, nil
}

// Set stores value for (query, topK) with the cache's configured TTL.
func (c *ResultCache) Set(ctx context.Context, query string, topK int32, value interface{}) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, c.key(query, topK), raw, c.ttl).Err()
}

// Invalidate drops all cached results for this shard. Called after a
// burst of new documents lands, so stale result sets don't linger for a
// full TTL.
func (c *ResultCache) Invalidate(ctx context.Context) error {
	iter := c.client.Scan(ctx, 0, c.prefix+":q:*", 0).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if err := iter.Err(); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	return c.client.Del(ctx, keys...).Err()
}
