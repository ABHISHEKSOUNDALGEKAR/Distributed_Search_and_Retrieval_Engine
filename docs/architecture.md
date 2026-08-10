# Architecture

## Overview

```mermaid
flowchart TB
    subgraph Crawl
        S[seed_urls.txt] --> F[Frontier<br/>per-host queues + min-heap]
        F --> RL[Rate limiter<br/>token bucket/host]
        F --> RB[robots.txt cache]
        RL --> FE[Fetcher<br/>HTTP + HTML extract]
        RB --> FE
        FE --> DD[Dedup<br/>SHA-256 exact +<br/>SimHash near-dup]
        DD -->|new links| F
    end

    DD -->|accepted doc| HR[Consistent hash ring<br/>SHA-256(url) -> shard]
    HR -->|gRPC IndexDocument| I0[indexer shard-0]
    HR -->|gRPC IndexDocument| I1[indexer shard-1]
    HR -->|gRPC IndexDocument| I2[indexer shard-2]

    I0 <-. cache .-> R[(Redis)]
    I1 <-. cache .-> R
    I2 <-. cache .-> R

    I0 -.metadata.-> PG[(PostgreSQL)]
    I1 -.metadata.-> PG
    I2 -.metadata.-> PG
    Crawl -.crawl_log.-> PG

    Q[Query service<br/>HTTP /search] -->|gRPC Search, fan-out| I0
    Q -->|gRPC Search, fan-out| I1
    Q -->|gRPC Search, fan-out| I2
    Q <-. merged-result cache .-> R

    Client((Client)) -->|GET /search?q=...| Q
```

## Why this shape

**Crawler as a pipeline of small, independently-testable stages.** The
frontier, rate limiter, robots cache, fetcher, and dedup filter are all
separate packages with no dependency on each other beyond plain data
(`internal/crawler/pipeline` is the only thing that wires them
together). That mirrors how a real crawler is usually built -- these are
the four subsystems that most often need independent tuning (frontier
scheduling policy, per-host rate, robots compliance, and dedup
sensitivity all get iterated on separately in practice).

**Politeness lives in the frontier, not the fetcher.** It would be
simpler to rate-limit right before the HTTP call, but that lets fast
workers pile up waiting on a slow host. Instead, `Frontier.Pop` uses a
min-heap keyed on "when is this host's next token available," so a
worker asking for work is handed a *different* host's URL while one host
is cooling down, instead of blocking. This is what makes `CRAWLER_WORKERS=16`
against `CRAWLER_RATE_PER_HOST=1` actually achieve 16x host-level
parallelism rather than 16 threads serializing on the same rate limiter.

**Consistent hashing for shard routing, not `hash(id) % N`.** Modulo
sharding reshuffles nearly every key when the shard count changes.
Consistent hashing with virtual nodes (`internal/indexer/hashring`, 150
replicas/shard) means adding a 4th shard only moves ~25% of documents,
not ~100%. This matters in particular for the Kubernetes deployment,
where the indexer StatefulSet is meant to be scaled without a full
reindex.

**Per-shard BM25, gateway-side score-sort merge.** A "true" global BM25
across shards would need every shard to agree on document frequency and
average document length for every term, which means either a
coordination round-trip per query or periodically syncing global
statistics -- both add latency/complexity for a ranking difference that
is usually small in practice once each shard has a reasonably large,
random sample of the corpus (which consistent hashing over URLs
approximately gives you). This project takes the standard sharded-search
tradeoff: score locally, merge globally by raw score. It's documented
here rather than hidden because it's a real, measurable approximation,
not a bug.

**Two cache layers, both optional.** Per-shard caching
(`internal/indexer/cache`) short-circuits repeated identical queries to
the *same* shard before they even hit the inverted index scan. Gateway
caching (`internal/queryservice/api`) short-circuits the entire
fan-out+merge for popular queries. Both are invalidated eagerly
(per-shard cache clears on every new document) rather than relying on
TTL alone, so search results aren't served stale for up to `CACHE_TTL_SECONDS`
after new content lands -- TTL is a backstop for correctness, not the
primary invalidation mechanism.

**Everything degrades instead of crashing when a dependency is down.**
Redis and Postgres are both optional at startup -- each service pings
its dependency once, logs a clear warning, and proceeds with that
feature disabled (no result cache; no durable metadata) rather than
failing to start. This was a deliberate choice so the failure-injection
scripts in `chaos/` demonstrate *graceful degradation* (fewer shards
contributing results, slightly slower/uncached responses) rather than
the whole system going down when one dependency does.

## Data flow: one document's life

1. Crawler pops a URL from the frontier once its host's rate limiter has
   a token and `robots.txt` allows it.
2. `fetcher.Fetch` retrieves and parses the page in one pass over the
   HTML token stream, pulling title, visible text, and outbound links.
3. `dedup.ContentHash` + `dedup.SimHash` check for exact/near duplicates
   against everything this crawler process has already seen.
4. If new: `hashring.Get(sha256(url))` picks the owning shard; the
   document is sent over gRPC `IndexDocument`.
5. The shard tokenizes title+body, updates its in-memory postings map,
   invalidates its Redis result cache, and asynchronously upserts
   durable metadata to Postgres.
6. Outbound links (if within `CRAWLER_MAX_DEPTH`) go back into the
   frontier.

## Data flow: one query's life

1. Client hits `GET /search?q=...&k=...` on the query gateway.
2. Gateway checks its Redis merged-result cache; on miss, it fans the
   query out to every shard concurrently over gRPC with a shared
   deadline (`FANOUT_TIMEOUT_MS`).
3. Each shard checks its own Redis cache; on miss, it tokenizes the
   query, walks its postings lists, scores candidates with BM25, and
   keeps the top-K via a bounded min-heap.
4. The gateway merges all shards' hits by score, truncates to the
   requested `k`, caches the merged response, and returns JSON.
5. If a shard errors or times out, its contribution is simply omitted --
   `shards_ok < shards_queried` in the response tells the caller (and
   the load test / dashboards) that the result set was partial.
