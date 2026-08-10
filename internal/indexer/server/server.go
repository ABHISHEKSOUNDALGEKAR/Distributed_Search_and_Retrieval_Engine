// Package server implements the gRPC IndexService for a single shard:
// accepting documents from the crawler and serving BM25 search requests
// from the query gateway, with a Redis-backed cache in front of Search.
package server

import (
	"context"
	"log"
	"time"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/cache"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/shard"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/pb"
)

// MetaStore is the subset of the Postgres store the indexer needs, kept
// as a narrow interface so the server package doesn't depend on the
// concrete postgres package (and is trivially mockable in tests).
type MetaStore interface {
	UpsertDocument(ctx context.Context, d MetaDoc) error
}

// MetaDoc mirrors postgres.DocumentMeta to avoid an import cycle; the
// cmd/indexer wiring layer converts between them.
type MetaDoc struct {
	ID          string
	URL         string
	Title       string
	ContentHash string
	ShardID     string
	FetchedAt   time.Time
}

// Server implements pb.IndexServiceServer.
type Server struct {
	pb.UnimplementedIndexServiceServer
	ShardID string
	Index   *shard.Index
	Cache   *cache.ResultCache
	Meta    MetaStore // optional; nil disables durable metadata writes
}

// New builds a Server for one shard.
func New(shardID string, idx *shard.Index, c *cache.ResultCache, meta MetaStore) *Server {
	return &Server{ShardID: shardID, Index: idx, Cache: c, Meta: meta}
}

// IndexDocument adds (or replaces) a document in this shard's in-memory
// index, invalidates the result cache so stale hits don't linger, and
// best-effort persists metadata to Postgres.
func (s *Server) IndexDocument(ctx context.Context, req *pb.IndexRequest) (*pb.IndexResponse, error) {
	doc := req.GetDocument()
	if doc == nil || doc.GetId() == "" {
		return &pb.IndexResponse{Success: false, ShardId: s.ShardID, Error: "missing document or id"}, nil
	}

	s.Index.AddDocument(doc.GetId(), doc.GetUrl(), doc.GetTitle(), doc.GetBody())
	metrics.IndexerDocsIndexed.WithLabelValues(s.ShardID).Inc()

	if s.Cache != nil {
		if err := s.Cache.Invalidate(ctx); err != nil {
			log.Printf("indexer[%s]: cache invalidate failed: %v", s.ShardID, err)
		}
	}

	if s.Meta != nil {
		go func() {
			metaCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := s.Meta.UpsertDocument(metaCtx, MetaDoc{
				ID: doc.GetId(), URL: doc.GetUrl(), Title: doc.GetTitle(),
				ShardID: s.ShardID, FetchedAt: time.UnixMilli(doc.GetFetchedAt()),
			}); err != nil {
				log.Printf("indexer[%s]: metadata upsert failed: %v", s.ShardID, err)
			}
		}()
	}

	return &pb.IndexResponse{Success: true, ShardId: s.ShardID}, nil
}

// Search serves a BM25 query against this shard, checking the Redis
// result cache first.
func (s *Server) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	start := time.Now()
	metrics.IndexerSearchRequests.WithLabelValues(s.ShardID).Inc()
	defer func() {
		metrics.IndexerSearchLatency.WithLabelValues(s.ShardID).Observe(time.Since(start).Seconds())
	}()

	if s.Cache != nil {
		var cached pb.SearchResponse
		if hit, err := s.Cache.Get(ctx, req.GetQuery(), req.GetTopK(), &cached); err == nil && hit {
			metrics.IndexerCacheHits.WithLabelValues(s.ShardID, "hit").Inc()
			cached.TookMs = time.Since(start).Milliseconds()
			return &cached, nil
		}
		metrics.IndexerCacheHits.WithLabelValues(s.ShardID, "miss").Inc()
	}

	hits := s.Index.Search(req.GetQuery(), int(req.GetTopK()))
	resp := &pb.SearchResponse{
		ShardId:       s.ShardID,
		ShardDocCount: int64(s.Index.DocCount()),
	}
	for _, h := range hits {
		resp.Hits = append(resp.Hits, &pb.SearchHit{
			DocId: h.DocID, Url: h.URL, Title: h.Title, Snippet: h.Snippet, Score: h.Score,
		})
	}
	resp.TookMs = time.Since(start).Milliseconds()

	if s.Cache != nil {
		if err := s.Cache.Set(ctx, req.GetQuery(), req.GetTopK(), resp); err != nil {
			log.Printf("indexer[%s]: cache set failed: %v", s.ShardID, err)
		}
	}
	return resp, nil
}

// Health reports liveness plus the current document count, used by the
// query gateway's shard discovery/health checks.
func (s *Server) Health(ctx context.Context, req *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: "SERVING", DocCount: int64(s.Index.DocCount()), ShardId: s.ShardID}, nil
}
