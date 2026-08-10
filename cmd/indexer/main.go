// Command indexer runs a single shard of the sharded inverted index: it
// accepts documents via gRPC from the crawler, serves BM25-ranked search
// requests (fanned out to it by the query service), and caches search
// results in Redis.
package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/cache"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/config"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/server"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/shard"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/pb"
	pgstore "github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/storage/postgres"
)

// metaAdapter satisfies server.MetaStore by delegating to a
// *pgstore.Store, translating between the two packages' doc-meta types
// so the server package doesn't need to import postgres directly.
type metaAdapter struct{ store *pgstore.Store }

func (m metaAdapter) UpsertDocument(ctx context.Context, d server.MetaDoc) error {
	return m.store.UpsertDocument(ctx, pgstore.DocumentMeta{
		ID: d.ID, URL: d.URL, Title: d.Title, ContentHash: d.ContentHash,
		ShardID: d.ShardID, FetchedAt: d.FetchedAt,
	})
}

func main() {
	cfg := config.Load()
	log.Printf("indexer: starting shard=%s grpc=%s redis=%s", cfg.ShardID, cfg.GRPCAddr, cfg.RedisAddr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	idx := shard.New(cfg.ShardID)

	resultCache := cache.New(cfg.RedisAddr, cfg.ShardID, cfg.CacheTTL)
	if err := resultCache.Ping(ctx); err != nil {
		log.Printf("indexer: redis unavailable at %s, running without result cache: %v", cfg.RedisAddr, err)
		resultCache = nil
	} else {
		defer resultCache.Close()
	}

	var meta server.MetaStore
	if store, err := pgstore.Connect(ctx, cfg.PostgresDSN); err != nil {
		log.Printf("indexer: postgres unavailable, continuing without durable metadata: %v", err)
	} else {
		defer store.Close()
		if err := store.Migrate(ctx); err != nil {
			log.Printf("indexer: migration failed: %v", err)
		}
		meta = metaAdapter{store: store}
	}

	srv := server.New(cfg.ShardID, idx, resultCache, meta)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		log.Fatalf("indexer: failed to listen on %s: %v", cfg.GRPCAddr, err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterIndexServiceServer(grpcServer, srv)

	go func() {
		if err := metrics.Serve(cfg.MetricsAddr); err != nil {
			log.Printf("indexer: metrics server exited: %v", err)
		}
	}()

	go func() {
		log.Printf("indexer: gRPC server listening on %s", cfg.GRPCAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("indexer: gRPC server failed: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("indexer: shutdown signal received, draining connections")
	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		grpcServer.Stop()
	}
	log.Println("indexer: exited cleanly")
}
