// Package fanout implements scatter-gather querying across every index
// shard: the query gateway asks all shards for their top-K matches in
// parallel, then merges the per-shard results into one globally ranked
// list. BM25 scores are comparable across shards because every shard
// tokenizes and scores identically, so a simple score-sort merge is
// valid (no cross-shard IDF normalization is attempted, matching how
// most sharded search systems trade a little ranking purity for
// horizontal scalability).
package fanout

import (
	"context"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/metrics"
	"github.com/ABHISHEKSOUNDALGEKAR/Distributed_Search_and_Retrieval_Engine/internal/pb"
)

// Result is the merged outcome of fanning a query out to every shard.
type Result struct {
	Hits          []*pb.SearchHit
	ShardsQueried int
	ShardsOK      int
	ShardErrors   map[string]string
	TookMs        int64
}

// Fanout holds one gRPC client per shard.
type Fanout struct {
	clients map[string]pb.IndexServiceClient
	timeout time.Duration
}

// New dials every shard address. Dialing is lazy/non-blocking (grpc.NewClient
// does not block on connection establishment), so an unreachable shard at
// startup doesn't prevent the gateway from booting; it will simply error
// on that shard for each query until it recovers.
func New(indexerAddrs []string, timeout time.Duration) (*Fanout, error) {
	clients := make(map[string]pb.IndexServiceClient, len(indexerAddrs))
	for _, addr := range indexerAddrs {
		cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		clients[addr] = pb.NewIndexServiceClient(cc)
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &Fanout{clients: clients, timeout: timeout}, nil
}

type shardResult struct {
	addr string
	resp *pb.SearchResponse
	err  error
}

// Search queries every shard concurrently and merges results by BM25
// score, descending, truncated to topK.
func (f *Fanout) Search(ctx context.Context, query string, topK int32) Result {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()

	resultsCh := make(chan shardResult, len(f.clients))
	var wg sync.WaitGroup
	for addr, client := range f.clients {
		wg.Add(1)
		go func(addr string, client pb.IndexServiceClient) {
			defer wg.Done()
			resp, err := client.Search(ctx, &pb.SearchRequest{Query: query, TopK: topK})
			resultsCh <- shardResult{addr: addr, resp: resp, err: err}
		}(addr, client)
	}
	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	out := Result{ShardErrors: make(map[string]string), ShardsQueried: len(f.clients)}
	var allHits []*pb.SearchHit
	for r := range resultsCh {
		if r.err != nil {
			out.ShardErrors[r.addr] = r.err.Error()
			metrics.QueryShardErrors.WithLabelValues(r.addr).Inc()
			continue
		}
		out.ShardsOK++
		allHits = append(allHits, r.resp.GetHits()...)
	}

	sort.Slice(allHits, func(i, j int) bool { return allHits[i].Score > allHits[j].Score })
	if int32(len(allHits)) > topK && topK > 0 {
		allHits = allHits[:topK]
	}
	out.Hits = allHits
	out.TookMs = time.Since(start).Milliseconds()
	return out
}
