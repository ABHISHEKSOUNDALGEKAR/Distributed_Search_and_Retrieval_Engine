// Package metrics centralizes the Prometheus collectors exported by all
// three services so /metrics endpoints stay consistent and Grafana
// dashboards can reference a single naming scheme.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// --- Crawler metrics ---
var (
	CrawlerURLsProcessed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_urls_processed_total",
		Help: "Total URLs popped from the frontier and processed.",
	})
	CrawlerFetchErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_fetch_errors_total",
		Help: "Total fetch failures (network errors or non-200 responses).",
	})
	CrawlerRobotsBlocked = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_robots_blocked_total",
		Help: "Total URLs skipped due to robots.txt disallow rules.",
	})
	CrawlerDuplicatesSkipped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_duplicates_skipped_total",
		Help: "Total pages skipped as exact or near duplicates.",
	})
	CrawlerDocsIndexed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_docs_indexed_total",
		Help: "Total documents successfully sent to an indexer shard.",
	})
	CrawlerIndexErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_index_errors_total",
		Help: "Total IndexDocument RPC failures.",
	})
	FrontierSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "crawler_frontier_size",
		Help: "Current number of URLs queued in the frontier.",
	})
)

// --- Indexer metrics ---
var (
	IndexerDocsIndexed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "indexer_docs_indexed_total",
		Help: "Total documents indexed, per shard.",
	}, []string{"shard"})
	IndexerSearchRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "indexer_search_requests_total",
		Help: "Total Search RPCs served, per shard.",
	}, []string{"shard"})
	IndexerSearchLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "indexer_search_latency_seconds",
		Help:    "Search RPC latency per shard.",
		Buckets: prometheus.DefBuckets,
	}, []string{"shard"})
	IndexerCacheHits = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "indexer_cache_hits_total",
		Help: "Redis cache hits/misses for search results, per shard.",
	}, []string{"shard", "result"})
)

// --- Query service metrics ---
var (
	QueryRequests = promauto.NewCounter(prometheus.CounterOpts{
		Name: "queryservice_requests_total",
		Help: "Total search requests received by the query gateway.",
	})
	QueryLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "queryservice_latency_seconds",
		Help:    "End-to-end query latency including fan-out to all shards.",
		Buckets: prometheus.DefBuckets,
	})
	QueryShardErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "queryservice_shard_errors_total",
		Help: "Errors encountered fanning a query out to a shard.",
	}, []string{"shard"})
	QueryCacheHits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "queryservice_cache_hits_total",
		Help: "Query results served from the Redis result cache.",
	})
	QueryCacheMisses = promauto.NewCounter(prometheus.CounterOpts{
		Name: "queryservice_cache_misses_total",
		Help: "Query results that required a full shard fan-out.",
	})
)

// Serve starts a blocking HTTP server exposing /metrics and /healthz on
// addr. Intended to be run in its own goroutine.
func Serve(addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return http.ListenAndServe(addr, mux)
}
