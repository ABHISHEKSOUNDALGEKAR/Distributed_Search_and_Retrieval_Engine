// Package hashring implements a consistent-hashing ring used to assign
// documents to index shards. Each physical shard is represented by a
// configurable number of virtual nodes on the ring so that adding or
// removing a shard only reshuffles a small, bounded fraction of keys
// instead of the whole keyspace.
package hashring

import (
	"errors"
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

// ErrEmptyRing is returned when a lookup is attempted on a ring with no
// members.
var ErrEmptyRing = errors.New("hashring: ring is empty")

// Ring is a thread-safe consistent-hash ring.
type Ring struct {
	mu       sync.RWMutex
	replicas int
	keys     []uint32          // sorted hash keys (virtual nodes)
	nodes    map[uint32]string // hash -> physical node id
	members  map[string]bool   // physical node id -> present
}

// New creates a ring with the given number of virtual nodes per physical
// member. 100-200 replicas gives a reasonably even distribution for a
// small number of shards.
func New(replicas int) *Ring {
	if replicas <= 0 {
		replicas = 150
	}
	return &Ring{
		replicas: replicas,
		nodes:    make(map[uint32]string),
		members:  make(map[string]bool),
	}
}

func hashKey(key string) uint32 {
	return crc32.ChecksumIEEE([]byte(key))
}

// Add inserts a physical node (e.g. "indexer-shard-0:9090") into the ring.
func (r *Ring) Add(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.members[node] {
		return
	}
	r.members[node] = true
	for i := 0; i < r.replicas; i++ {
		h := hashKey(node + "#" + strconv.Itoa(i))
		r.nodes[h] = node
		r.keys = append(r.keys, h)
	}
	sort.Slice(r.keys, func(i, j int) bool { return r.keys[i] < r.keys[j] })
}

// Remove takes a physical node out of the ring.
func (r *Ring) Remove(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.members[node] {
		return
	}
	delete(r.members, node)
	newKeys := r.keys[:0]
	for _, h := range r.keys {
		if r.nodes[h] == node {
			delete(r.nodes, h)
			continue
		}
		newKeys = append(newKeys, h)
	}
	r.keys = newKeys
}

// Get returns the physical node responsible for key, walking clockwise
// around the ring from hash(key) to the first virtual node.
func (r *Ring) Get(key string) (string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.keys) == 0 {
		return "", ErrEmptyRing
	}
	h := hashKey(key)
	idx := sort.Search(len(r.keys), func(i int) bool { return r.keys[i] >= h })
	if idx == len(r.keys) {
		idx = 0
	}
	return r.nodes[r.keys[idx]], nil
}

// Members returns a stable, sorted snapshot of the physical nodes
// currently on the ring.
func (r *Ring) Members() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.members))
	for m := range r.members {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

// Len returns the number of physical members on the ring.
func (r *Ring) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.members)
}
