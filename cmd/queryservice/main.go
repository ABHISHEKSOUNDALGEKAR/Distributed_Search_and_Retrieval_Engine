// Command queryservice is the fan-out gateway: it accepts HTTP search
// requests, queries every index shard concurrently over gRPC, merges the
// BM25-ranked results, and caches the merged response in Redis.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/cache"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/queryservice/api"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/queryservice/config"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/queryservice/fanout"
)

func main() {
	cfg := config.Load()
	log.Printf("queryservice: starting http=%s indexers=%v", cfg.HTTPAddr, cfg.IndexerAddrs)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fo, err := fanout.New(cfg.IndexerAddrs, cfg.FanoutTimeout)
	if err != nil {
		log.Fatalf("queryservice: failed to build fanout client: %v", err)
	}

	resultCache := cache.New(cfg.RedisAddr, "gateway", cfg.CacheTTL)
	if err := resultCache.Ping(ctx); err != nil {
		log.Printf("queryservice: redis unavailable at %s, running without result cache: %v", cfg.RedisAddr, err)
		resultCache = nil
	} else {
		defer resultCache.Close()
	}

	handler := api.New(fo, resultCache)
	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if err := metrics.Serve(cfg.MetricsAddr); err != nil {
			log.Printf("queryservice: metrics server exited: %v", err)
		}
	}()

	go func() {
		log.Printf("queryservice: HTTP server listening on %s", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("queryservice: HTTP server failed: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("queryservice: shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("queryservice: graceful shutdown failed: %v", err)
	}
	log.Println("queryservice: exited cleanly")
}
