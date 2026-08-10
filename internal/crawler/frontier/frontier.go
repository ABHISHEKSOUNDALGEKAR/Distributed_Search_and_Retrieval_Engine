// Package frontier implements the crawler's URL frontier: a politeness-
// aware scheduler that keeps one FIFO queue per host and only ever hands
// out a URL for a host once that host's rate limiter says it's ready.
// This is what stops the crawler from hitting one site 100 times a
// second just because that site happened to have 100 links discovered at
// once.
package frontier

import (
	"container/heap"
	"context"
	"errors"
	"net/url"
	"sync"
	"time"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/ratelimit"
)

// ErrClosed is returned by Pop once the frontier has been closed and
// drained.
var ErrClosed = errors.New("frontier: closed")

// Item is a single URL waiting to be fetched.
type Item struct {
	URL   string
	Host  string
	Depth int
}

type hostQueue struct {
	host      string
	items     []Item
	nextReady time.Time
	heapIndex int
}

// hostHeap orders host queues by their nextReady time so Pop always
// serves the host that has been waiting longest without violating its
// rate limit.
type hostHeap []*hostQueue

func (h hostHeap) Len() int           { return len(h) }
func (h hostHeap) Less(i, j int) bool { return h[i].nextReady.Before(h[j].nextReady) }
func (h hostHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].heapIndex = i; h[j].heapIndex = j }
func (h *hostHeap) Push(x interface{}) {
	q := x.(*hostQueue)
	q.heapIndex = len(*h)
	*h = append(*h, q)
}
func (h *hostHeap) Pop() interface{} {
	old := *h
	n := len(old)
	q := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return q
}

// Frontier is the concurrency-safe, politeness-aware URL scheduler.
type Frontier struct {
	mu           sync.Mutex
	cond         *sync.Cond
	queues       map[string]*hostQueue
	ring         hostHeap
	seen         map[string]struct{}
	limiter      *ratelimit.HostLimiter
	maxPerHost   int
	enqueuedHost map[string]int
	closed       bool
	size         int
}

// New creates a Frontier backed by the given per-host rate limiter.
// maxPerHost caps how many URLs from a single host will ever be
// enqueued, bounding how much a single large site can dominate a crawl.
func New(limiter *ratelimit.HostLimiter, maxPerHost int) *Frontier {
	f := &Frontier{
		queues:       make(map[string]*hostQueue),
		seen:         make(map[string]struct{}),
		limiter:      limiter,
		maxPerHost:   maxPerHost,
		enqueuedHost: make(map[string]int),
	}
	f.cond = sync.NewCond(&f.mu)
	heap.Init(&f.ring)
	return f
}

// Push adds rawURL to the frontier at the given crawl depth. Duplicate
// URLs (already seen) and URLs past the per-host budget are silently
// dropped.
func (f *Frontier) Push(rawURL string, depth int) bool {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return false
	}
	norm := normalizeURL(u)

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false
	}
	if _, ok := f.seen[norm]; ok {
		return false
	}
	if f.maxPerHost > 0 && f.enqueuedHost[u.Host] >= f.maxPerHost {
		return false
	}
	f.seen[norm] = struct{}{}
	f.enqueuedHost[u.Host]++

	q, ok := f.queues[u.Host]
	if !ok {
		q = &hostQueue{host: u.Host, nextReady: time.Now()}
		f.queues[u.Host] = q
		heap.Push(&f.ring, q)
	}
	q.items = append(q.items, Item{URL: norm, Host: u.Host, Depth: depth})
	f.size++
	f.cond.Signal()
	return true
}

// Pop blocks until a URL is ready to be fetched (respecting per-host
// rate limits), the context is cancelled, or the frontier is closed.
func (f *Frontier) Pop(ctx context.Context) (Item, error) {
	f.mu.Lock()
	for {
		if f.closed && f.size == 0 {
			f.mu.Unlock()
			return Item{}, ErrClosed
		}
		if len(f.ring) == 0 {
			// Nothing queued at all; wait for a Push or cancellation.
			waitCh := make(chan struct{})
			go func() { f.cond.Wait(); close(waitCh) }()
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return Item{}, ctx.Err()
			}
		}

		top := f.ring[0]
		now := time.Now()
		if top.nextReady.After(now) {
			wait := top.nextReady.Sub(now)
			f.mu.Unlock()
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return Item{}, ctx.Err()
			}
			f.mu.Lock()
			continue
		}

		heap.Pop(&f.ring)
		item := top.items[0]
		top.items = top.items[1:]
		f.size--

		delay := 200 * time.Millisecond
		if f.limiter != nil {
			delay = f.limiter.NextAvailable(top.host)
			if delay == 0 {
				delay = 200 * time.Millisecond // still consumed a token just now
			}
		}
		if len(top.items) > 0 {
			top.nextReady = time.Now().Add(delay)
			heap.Push(&f.ring, top)
		} else {
			delete(f.queues, top.host)
		}
		f.mu.Unlock()
		return item, nil
	}
}

// Close marks the frontier as closed; Pop returns ErrClosed once drained.
func (f *Frontier) Close() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.cond.Broadcast()
}

// Len returns the number of URLs currently queued.
func (f *Frontier) Len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.size
}

// normalizeURL strips fragments and trailing slashes so equivalent URLs
// dedupe against the same seen-key.
func normalizeURL(u *url.URL) string {
	u2 := *u
	u2.Fragment = ""
	s := u2.String()
	if len(s) > 1 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
