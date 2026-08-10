// Package api exposes the query gateway's public HTTP surface: a search
// endpoint that fans out to every index shard, merges results, and
// serves from a Redis result cache when possible.
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/cache"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/queryservice/fanout"
)

// SearchResponse is the JSON shape returned by GET /search.
type SearchResponse struct {
	Query         string `json:"query"`
	Hits          []Hit  `json:"hits"`
	ShardsQueried int    `json:"shards_queried"`
	ShardsOK      int    `json:"shards_ok"`
	CacheHit      bool   `json:"cache_hit"`
	TookMs        int64  `json:"took_ms"`
}

// Hit is a single search result in the gateway's public JSON shape.
type Hit struct {
	DocID   string  `json:"doc_id"`
	URL     string  `json:"url"`
	Title   string  `json:"title"`
	Snippet string  `json:"snippet"`
	Score   float64 `json:"score"`
}

// Handler wires the fanout engine and optional result cache into HTTP
// handlers.
type Handler struct {
	Fanout *fanout.Fanout
	Cache  *cache.ResultCache // may be nil
}

// New builds a Handler.
func New(f *fanout.Fanout, c *cache.ResultCache) *Handler {
	return &Handler{Fanout: f, Cache: c}
}

// Routes returns an http.Handler with all routes registered.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/search", h.handleSearch)
	mux.HandleFunc("/healthz", h.handleHealthz)
	return mux
}

func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (h *Handler) handleSearch(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	metrics.QueryRequests.Inc()
	defer func() { metrics.QueryLatency.Observe(time.Since(start).Seconds()) }()

	query := r.URL.Query().Get("q")
	if query == "" {
		http.Error(w, `{"error":"missing required query param 'q'"}`, http.StatusBadRequest)
		return
	}
	topK := int32(10)
	if k := r.URL.Query().Get("k"); k != "" {
		if n, err := strconv.Atoi(k); err == nil && n > 0 && n <= 100 {
			topK = int32(n)
		}
	}

	ctx := r.Context()

	if h.Cache != nil {
		var cached SearchResponse
		if hit, err := h.Cache.Get(ctx, query, topK, &cached); err == nil && hit {
			metrics.QueryCacheHits.Inc()
			cached.CacheHit = true
			cached.TookMs = time.Since(start).Milliseconds()
			writeJSON(w, http.StatusOK, cached)
			return
		}
		metrics.QueryCacheMisses.Inc()
	}

	result := h.Fanout.Search(ctx, query, topK)
	resp := SearchResponse{
		Query:         query,
		ShardsQueried: result.ShardsQueried,
		ShardsOK:      result.ShardsOK,
		TookMs:        result.TookMs,
	}
	for _, hit := range result.Hits {
		resp.Hits = append(resp.Hits, Hit{
			DocID: hit.GetDocId(), URL: hit.GetUrl(), Title: hit.GetTitle(),
			Snippet: hit.GetSnippet(), Score: hit.GetScore(),
		})
	}

	if h.Cache != nil {
		go func() {
			setCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = h.Cache.Set(setCtx, query, topK, resp)
		}()
	}

	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
