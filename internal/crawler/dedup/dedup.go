// Package dedup detects exact and near-duplicate pages so the pipeline
// doesn't waste index capacity on mirrors, tracking pixels, or
// boilerplate-only pages that differ solely in ads/navigation.
package dedup

import (
	"crypto/sha256"
	"encoding/hex"
	"math/bits"
	"regexp"
	"strings"
	"sync"
)

// Filter tracks seen exact-content hashes and approximate SimHash
// fingerprints for near-duplicate detection.
type Filter struct {
	mu         sync.Mutex
	exact      map[string]struct{}
	simhashes  []uint64
	maxSimhash int  // cap the near-dup comparison set to bound CPU cost
	threshold  int  // max Hamming distance considered a near-duplicate
	enabled    bool // near-dup checking can be disabled for throughput
}

// New creates a dedup filter. hammingThreshold of 3-6 bits (out of 64) is
// a reasonable near-duplicate cutoff for SimHash.
func New(hammingThreshold int, enableNearDup bool) *Filter {
	return &Filter{
		exact:      make(map[string]struct{}),
		maxSimhash: 200000,
		threshold:  hammingThreshold,
		enabled:    enableNearDup,
	}
}

// ContentHash returns a stable SHA-256 hex digest of normalized content.
func ContentHash(content string) string {
	norm := normalize(content)
	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:])
}

var wsRe = regexp.MustCompile(`\s+`)

func normalize(s string) string {
	s = strings.ToLower(s)
	return strings.TrimSpace(wsRe.ReplaceAllString(s, " "))
}

// SeenExact reports whether this exact content hash has already been
// indexed, and records it if not.
func (f *Filter) SeenExact(hash string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.exact[hash]; ok {
		return true
	}
	f.exact[hash] = struct{}{}
	return false
}

// SeenNearDuplicate computes a SimHash fingerprint for content and checks
// it against previously seen fingerprints within the configured Hamming
// distance threshold. Returns true (and does NOT record) if a near-dup is
// found; otherwise records the fingerprint and returns false.
func (f *Filter) SeenNearDuplicate(content string) bool {
	if !f.enabled {
		return false
	}
	fp := SimHash(content)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, existing := range f.simhashes {
		if hamming(fp, existing) <= f.threshold {
			return true
		}
	}
	if len(f.simhashes) < f.maxSimhash {
		f.simhashes = append(f.simhashes, fp)
	}
	return false
}

func hamming(a, b uint64) int {
	return bits.OnesCount64(a ^ b)
}

var shingleRe = regexp.MustCompile(`[a-z0-9']+`)

// SimHash computes a 64-bit locality-sensitive fingerprint over word
// shingles of the content, following Moses Charikar's simhash scheme:
// each shingle is hashed, and each bit position is voted on by every
// shingle's hash bit (+1/-1), with the sign of the sum determining the
// final bit.
func SimHash(content string) uint64 {
	words := shingleRe.FindAllString(strings.ToLower(content), -1)
	if len(words) == 0 {
		return 0
	}
	const shingleSize = 3
	var vec [64]int
	count := 0
	for i := 0; i+shingleSize <= len(words); i++ {
		shingle := strings.Join(words[i:i+shingleSize], " ")
		h := fnv64a(shingle)
		for b := 0; b < 64; b++ {
			if h&(1<<uint(b)) != 0 {
				vec[b]++
			} else {
				vec[b]--
			}
		}
		count++
	}
	if count == 0 {
		return fnv64a(strings.Join(words, " "))
	}
	var out uint64
	for b := 0; b < 64; b++ {
		if vec[b] > 0 {
			out |= 1 << uint(b)
		}
	}
	return out
}

func fnv64a(s string) uint64 {
	const offset64 = 14695981039346656037
	const prime64 = 1099511628211
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}
