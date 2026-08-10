// Package shard implements one shard of the sharded inverted index: an
// in-memory term -> postings map, scored at query time with BM25. Each
// indexer process owns exactly one shard; documents are routed to shards
// upstream by the crawler via consistent hashing.
package shard

import (
	"container/heap"
	"regexp"
	"strings"
	"sync"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/bm25"
)

// Posting is one occurrence record: a document containing a term, and
// how many times the term appears in it.
type Posting struct {
	DocID string
	Freq  int
}

// StoredDoc is the in-memory representation of an indexed document.
type StoredDoc struct {
	ID     string
	URL    string
	Title  string
	Body   string
	Length int // token count, used for BM25 length normalization
}

// Hit is a single scored search result.
type Hit struct {
	DocID   string
	URL     string
	Title   string
	Snippet string
	Score   float64
}

// Index is a single shard's in-memory inverted index. All exported
// methods are safe for concurrent use.
type Index struct {
	mu       sync.RWMutex
	postings map[string][]Posting  // term -> postings list
	docs     map[string]*StoredDoc // docID -> document
	totalLen int64                 // sum of all doc lengths, for avgDocLen
	shardID  string
}

// New creates an empty shard index identified by shardID (used in logs
// and metrics labels).
func New(shardID string) *Index {
	return &Index{
		postings: make(map[string][]Posting),
		docs:     make(map[string]*StoredDoc),
		shardID:  shardID,
	}
}

var tokenRe = regexp.MustCompile(`[a-z0-9]+`)

// Tokenize lowercases and splits text into alphanumeric tokens. It is
// intentionally simple (no stemming/stopwording) so search behavior is
// easy to reason about; a production system would plug in a real
// analyzer here.
func Tokenize(text string) []string {
	return tokenRe.FindAllString(strings.ToLower(text), -1)
}

// AddDocument tokenizes and indexes a document, replacing any prior
// version of the same doc ID.
func (idx *Index) AddDocument(id, url, title, body string) {
	tokens := Tokenize(title + " " + body)
	termFreq := make(map[string]int, len(tokens))
	for _, t := range tokens {
		termFreq[t]++
	}

	doc := &StoredDoc{ID: id, URL: url, Title: title, Body: body, Length: len(tokens)}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if old, exists := idx.docs[id]; exists {
		idx.removeLocked(old)
	}
	idx.docs[id] = doc
	idx.totalLen += int64(doc.Length)
	for term, freq := range termFreq {
		idx.postings[term] = append(idx.postings[term], Posting{DocID: id, Freq: freq})
	}
}

// removeLocked drops a document's postings. Callers must hold idx.mu.
func (idx *Index) removeLocked(doc *StoredDoc) {
	tokens := Tokenize(doc.Title + " " + doc.Body)
	seen := make(map[string]bool, len(tokens))
	for _, t := range tokens {
		if seen[t] {
			continue
		}
		seen[t] = true
		list := idx.postings[t]
		for i, p := range list {
			if p.DocID == doc.ID {
				idx.postings[t] = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(idx.postings[t]) == 0 {
			delete(idx.postings, t)
		}
	}
	idx.totalLen -= int64(doc.Length)
	delete(idx.docs, doc.ID)
}

// DocCount returns how many documents this shard currently holds.
func (idx *Index) DocCount() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.docs)
}

// scoredHeap is a min-heap of Hits ordered by Score, used to keep only
// the top-K results while scanning candidate documents.
type scoredHeap []Hit

func (h scoredHeap) Len() int            { return len(h) }
func (h scoredHeap) Less(i, j int) bool  { return h[i].Score < h[j].Score }
func (h scoredHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *scoredHeap) Push(x interface{}) { *h = append(*h, x.(Hit)) }
func (h *scoredHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// Search runs a BM25 query against this shard and returns up to topK
// hits ordered by descending score.
func (idx *Index) Search(query string, topK int) []Hit {
	if topK <= 0 {
		topK = 10
	}
	terms := Tokenize(query)
	if len(terms) == 0 {
		return nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	totalDocs := len(idx.docs)
	if totalDocs == 0 {
		return nil
	}
	avgDocLen := float64(idx.totalLen) / float64(totalDocs)

	// Accumulate BM25 scores per candidate document across all query terms.
	scores := make(map[string]float64)
	dedupTerms := dedupe(terms)
	for _, term := range dedupTerms {
		postings := idx.postings[term]
		docFreq := len(postings)
		if docFreq == 0 {
			continue
		}
		for _, p := range postings {
			doc := idx.docs[p.DocID]
			if doc == nil {
				continue
			}
			scores[p.DocID] += bm25.Score(p.Freq, doc.Length, avgDocLen, docFreq, totalDocs)
		}
	}

	h := &scoredHeap{}
	heap.Init(h)
	for docID, score := range scores {
		doc := idx.docs[docID]
		if doc == nil {
			continue
		}
		hit := Hit{DocID: docID, URL: doc.URL, Title: doc.Title, Snippet: snippet(doc.Body, 200), Score: score}
		if h.Len() < topK {
			heap.Push(h, hit)
		} else if h.Len() > 0 && score > (*h)[0].Score {
			heap.Pop(h)
			heap.Push(h, hit)
		}
	}

	results := make([]Hit, h.Len())
	for i := len(results) - 1; i >= 0; i-- {
		results[i] = heap.Pop(h).(Hit)
	}
	return results
}

func dedupe(terms []string) []string {
	seen := make(map[string]bool, len(terms))
	out := make([]string, 0, len(terms))
	for _, t := range terms {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

func snippet(body string, maxLen int) string {
	body = strings.TrimSpace(body)
	if len(body) <= maxLen {
		return body
	}
	return body[:maxLen] + "..."
}
