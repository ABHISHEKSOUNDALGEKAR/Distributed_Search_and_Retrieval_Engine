// Command crawler runs the concurrent Go web crawler: it reads seed URLs,
// walks the frontier with per-host politeness, dedups content, and pushes
// newly discovered documents to the sharded indexer over gRPC.
package main

import (
	"bufio"
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/config"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/dedup"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/fetcher"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/frontier"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/pipeline"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/ratelimit"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/robots"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	pgstore "github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/storage/postgres"
)

func main() {
	cfg := config.Load()
	log.Printf("crawler: starting with %d workers, max depth %d, indexers=%v", cfg.WorkerCount, cfg.MaxDepth, cfg.IndexerAddrs)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := pgstore.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Printf("crawler: postgres unavailable, continuing without crawl-state persistence: %v", err)
		store = nil
	} else {
		defer store.Close()
		if err := store.Migrate(ctx); err != nil {
			log.Printf("crawler: migration failed: %v", err)
		}
	}

	limiter := ratelimit.New(cfg.RateLimitPerHost, cfg.RateLimitPerHost*3)
	fr := frontier.New(limiter, cfg.MaxPagesPerHost)
	fe := fetcher.New(cfg.RequestTimeout, cfg.UserAgent)
	rb := robots.New(cfg.UserAgent, cfg.RequestTimeout)
	dd := dedup.New(4, true)

	var pl *pipeline.Pipeline
	if store != nil {
		pl, err = pipeline.New(fr, fe, rb, dd, store, cfg.MaxDepth, cfg.IndexerAddrs)
	} else {
		pl, err = pipeline.New(fr, fe, rb, dd, nil, cfg.MaxDepth, cfg.IndexerAddrs)
	}
	if err != nil {
		log.Fatalf("crawler: failed to build pipeline: %v", err)
	}

	seeds := loadSeeds(cfg.SeedsFile)
	for _, s := range seeds {
		fr.Push(s, 0)
	}
	log.Printf("crawler: seeded %d URLs", len(seeds))

	go func() {
		if err := metrics.Serve(cfg.MetricsAddr); err != nil {
			log.Printf("crawler: metrics server exited: %v", err)
		}
	}()

	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				metrics.FrontierSize.Set(float64(fr.Len()))
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < cfg.WorkerCount; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			pl.RunWorker(ctx, id)
		}(i)
	}

	<-ctx.Done()
	log.Println("crawler: shutdown signal received, closing frontier")
	fr.Close()
	wg.Wait()
	log.Println("crawler: all workers drained, exiting")
}

func loadSeeds(path string) []string {
	f, err := os.Open(path)
	if err != nil {
		log.Printf("crawler: could not open seeds file %s: %v", path, err)
		return nil
	}
	defer f.Close()

	var urls []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		urls = append(urls, line)
	}
	return urls
}
