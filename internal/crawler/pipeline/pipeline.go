// Package pipeline wires together the frontier, robots/rate-limit
// policy, fetcher, and dedup filter into the crawl workers, then routes
// each newly-indexed document to the correct shard via consistent
// hashing and pushes it to that shard's indexer over gRPC.
package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/dedup"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/fetcher"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/frontier"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/crawler/robots"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/indexer/hashring"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/pb"
)

// CrawlStore persists crawl outcomes for observability and resumability.
// Implemented by internal/storage/postgres.Store.
type CrawlStore interface {
	RecordFetch(ctx context.Context, url string, depth int, statusCode int, fetchErr string) error
}

// Pipeline owns all the crawl workers and their shared dependencies.
type Pipeline struct {
	Frontier   *frontier.Frontier
	Fetcher    *fetcher.Fetcher
	Robots     *robots.Cache
	Dedup      *dedup.Filter
	Ring       *hashring.Ring
	Store      CrawlStore
	MaxDepth   int
	indexConns map[string]pb.IndexServiceClient
}

// New wires a Pipeline. indexerAddrs are "host:port" gRPC targets, one
// per shard; they are also the ring's member IDs so ring.Get(docID)
// yields a key present in indexConns.
func New(fr *frontier.Frontier, fe *fetcher.Fetcher, rb *robots.Cache, dd *dedup.Filter, store CrawlStore, maxDepth int, indexerAddrs []string) (*Pipeline, error) {
	ring := hashring.New(150)
	conns := make(map[string]pb.IndexServiceClient, len(indexerAddrs))
	for _, addr := range indexerAddrs {
		cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		conns[addr] = pb.NewIndexServiceClient(cc)
		ring.Add(addr)
	}
	return &Pipeline{
		Frontier:   fr,
		Fetcher:    fe,
		Robots:     rb,
		Dedup:      dd,
		Ring:       ring,
		Store:      store,
		MaxDepth:   maxDepth,
		indexConns: conns,
	}, nil
}

// RunWorker pulls items from the frontier until ctx is cancelled or the
// frontier is closed and drained. Call this once per goroutine.
func (p *Pipeline) RunWorker(ctx context.Context, id int) {
	for {
		item, err := p.Frontier.Pop(ctx)
		if err != nil {
			return
		}
		p.process(ctx, item)
	}
}

func (p *Pipeline) process(ctx context.Context, item frontier.Item) {
	metrics.CrawlerURLsProcessed.Inc()

	if !p.Robots.Allowed(item.URL) {
		metrics.CrawlerRobotsBlocked.Inc()
		p.recordFetch(ctx, item, 0, "blocked by robots.txt")
		return
	}

	fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	page, err := p.Fetcher.Fetch(fetchCtx, item.URL)
	cancel()
	if err != nil {
		metrics.CrawlerFetchErrors.Inc()
		status := 0
		if page != nil {
			status = page.StatusCode
		}
		p.recordFetch(ctx, item, status, err.Error())
		return
	}
	p.recordFetch(ctx, item, page.StatusCode, "")

	if page.Body == "" {
		return // non-HTML or empty page, nothing to index/expand
	}

	hash := dedup.ContentHash(page.Body)
	if p.Dedup.SeenExact(hash) {
		metrics.CrawlerDuplicatesSkipped.Inc()
	} else if p.Dedup.SeenNearDuplicate(page.Body) {
		metrics.CrawlerDuplicatesSkipped.Inc()
	} else {
		p.indexDocument(ctx, page)
	}

	if item.Depth < p.MaxDepth {
		for _, link := range page.Links {
			p.Frontier.Push(link, item.Depth+1)
		}
	}
}

func (p *Pipeline) indexDocument(ctx context.Context, page *fetcher.Page) {
	docID := docIDFor(page.FinalURL)
	shardAddr, err := p.Ring.Get(docID)
	if err != nil {
		log.Printf("pipeline: no shards available: %v", err)
		return
	}
	client, ok := p.indexConns[shardAddr]
	if !ok {
		log.Printf("pipeline: no client for shard %s", shardAddr)
		return
	}

	title := page.Title
	if len(title) > 512 {
		title = title[:512]
	}
	body := page.Body
	const maxBody = 200_000
	if len(body) > maxBody {
		body = body[:maxBody]
	}

	req := &pb.IndexRequest{
		Document: &pb.Document{
			Id:        docID,
			Url:       page.FinalURL,
			Title:     title,
			Body:      body,
			FetchedAt: page.FetchedAt.UnixMilli(),
			Metadata:  map[string]string{"content_type": page.ContentType},
		},
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := client.IndexDocument(callCtx, req)
	if err != nil {
		metrics.CrawlerIndexErrors.Inc()
		log.Printf("pipeline: index rpc to %s failed: %v", shardAddr, err)
		return
	}
	if !resp.Success {
		metrics.CrawlerIndexErrors.Inc()
		log.Printf("pipeline: shard %s rejected doc %s: %s", shardAddr, docID, resp.Error)
		return
	}
	metrics.CrawlerDocsIndexed.Inc()
}

func (p *Pipeline) recordFetch(ctx context.Context, item frontier.Item, status int, ferr string) {
	if p.Store == nil {
		return
	}
	storeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Store.RecordFetch(storeCtx, item.URL, item.Depth, status, ferr); err != nil {
		log.Printf("pipeline: failed to record fetch state: %v", err)
	}
	_ = ctx
}

func docIDFor(url string) string {
	sum := sha256.Sum256([]byte(url))
	return hex.EncodeToString(sum[:])
}
