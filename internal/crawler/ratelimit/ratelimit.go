// Package ratelimit provides a per-host token-bucket limiter so the
// crawler never hammers a single site regardless of how many links to it
// are sitting in the frontier.
package ratelimit

import (
	"context"
	"sync"
	"time"
)

type bucket struct {
	tokens     float64
	max        float64
	refillRate float64 // tokens per second
	lastRefill time.Time
}

// HostLimiter manages one token bucket per host, created lazily on first
// use so memory is proportional to the number of hosts actually crawled.
type HostLimiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	rate    float64
	burst   float64
}

// New creates a limiter allowing `rate` requests/sec per host, with a
// burst capacity of `burst` tokens.
func New(rate float64, burst float64) *HostLimiter {
	if rate <= 0 {
		rate = 1
	}
	if burst <= 0 {
		burst = rate
	}
	return &HostLimiter{
		buckets: make(map[string]*bucket),
		rate:    rate,
		burst:   burst,
	}
}

func (l *HostLimiter) getBucket(host string) *bucket {
	b, ok := l.buckets[host]
	if !ok {
		b = &bucket{tokens: l.burst, max: l.burst, refillRate: l.rate, lastRefill: time.Now()}
		l.buckets[host] = b
	}
	return b
}

func (b *bucket) refill() {
	now := time.Now()
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.tokens += elapsed * b.refillRate
	if b.tokens > b.max {
		b.tokens = b.max
	}
	b.lastRefill = now
}

// Allow reports whether a request to host may proceed immediately,
// consuming a token if so.
func (l *HostLimiter) Allow(host string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.getBucket(host)
	b.refill()
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// Wait blocks (respecting ctx) until a token for host is available.
func (l *HostLimiter) Wait(ctx context.Context, host string) error {
	for {
		if l.Allow(host) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// NextAvailable returns how long the caller should wait before host is
// likely to have a token again. Used by the frontier to schedule hosts
// without busy-waiting.
func (l *HostLimiter) NextAvailable(host string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.getBucket(host)
	b.refill()
	if b.tokens >= 1 {
		return 0
	}
	deficit := 1 - b.tokens
	return time.Duration(deficit/b.refillRate*1000) * time.Millisecond
}
