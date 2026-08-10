# Distributed Search & Retrieval Engine

A horizontally-sharded web search engine: a polite, concurrent Go crawler
feeds a dedup pipeline, documents are routed by consistent hashing to one
of several BM25-ranked index shards, and a fan-out query gateway merges
results across shards with a Redis result cache in front. Everything
runs in Docker Compose locally and ships with Kubernetes manifests,
Prometheus/Grafana monitoring, a Locust load test, and a Docker-based
failure-injection harness.

**Stack:** Go, Python, gRPC, Redis, PostgreSQL, Docker, Kubernetes

## Architecture

```
                         ┌─────────────┐
   seed URLs ──────────▶ │   crawler   │
                         │ (Go, N wkrs)│
                         └──────┬──────┘
                 frontier, robots.txt, rate limiter,
                 SimHash/SHA-256 dedup, HTML extraction
                                │
                    consistent hash ring (doc ID)
                                │
              ┌─────────────────┼─────────────────┐
              ▼                 ▼                 ▼
       ┌────────────┐   ┌────────────┐   ┌────────────┐
       │  indexer   │   │  indexer   │   │  indexer   │
       │  shard-0   │   │  shard-1   │   │  shard-2   │
       │ (BM25 +    │   │ (BM25 +    │   │ (BM25 +    │
       │  Redis)    │   │  Redis)    │   │  Redis)    │
       └─────┬──────┘   └─────┬──────┘   └─────┬──────┘
             │  gRPC Search (scatter)           │
             └────────────────┬──────────────────┘
                               ▼
                      ┌──────────────────┐
   HTTP GET /search ─▶│   query service  │
                      │ (fan-out + merge │
                      │  + Redis cache)  │
                      └──────────────────┘

  PostgreSQL: crawl_log, documents, shards (durable metadata, all services)
  Prometheus + Grafana: /metrics on every service
```

See [docs/architecture.md](docs/architecture.md) for the full design
writeup, including why each piece is built the way it is.

## Repo layout

```
cmd/crawler/          entrypoint: crawl loop
cmd/indexer/           entrypoint: one shard's gRPC server
cmd/queryservice/      entrypoint: fan-out HTTP gateway
internal/crawler/      frontier, rate limiter, robots.txt, dedup, fetcher, pipeline
internal/indexer/      consistent-hash ring, shard index, BM25, Redis cache, gRPC server
internal/queryservice/ fan-out client, HTTP API
internal/storage/postgres/  durable metadata layer (crawl log, documents, shards)
internal/metrics/      shared Prometheus collectors
internal/pb/            generated gRPC/protobuf code
proto/                  .proto source
storage/migrations/     versioned SQL schema
k8s/                    Kubernetes manifests (kustomize-able)
monitoring/             Prometheus config + Grafana dashboard/provisioning
loadtest/               Locust load test
chaos/                  Docker-based failure-injection harness
docker-compose.yml       full local stack (3 shards, redis, postgres, prometheus, grafana)
```

## Quickstart (Docker Compose)

Requires Docker and Docker Compose.

```bash
docker compose up --build -d
docker compose ps          # postgres, redis, indexer-0/1/2, queryservice, crawler, prometheus, grafana

# crawl starts automatically from scripts/seed_urls.txt; give it ~30-60s
curl "http://localhost:8080/search?q=distributed+systems&k=5" | jq
```

- Query gateway: http://localhost:8080/search?q=...
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (anonymous viewer access enabled; dashboard "Distributed Search & Retrieval Engine" is auto-provisioned)
- Indexer shard gRPC ports: 9101/9102/9103 on the host, mapped from each shard's internal `:9101`

Tear down: `docker compose down -v`.

## Running locally without Docker

```bash
go build ./...
# terminal 1-3: one indexer per shard
SHARD_ID=shard-0 GRPC_ADDR=:9101 METRICS_ADDR=:9201 ./bin/indexer
SHARD_ID=shard-1 GRPC_ADDR=:9102 METRICS_ADDR=:9202 ./bin/indexer
SHARD_ID=shard-2 GRPC_ADDR=:9103 METRICS_ADDR=:9203 ./bin/indexer
# terminal 4
INDEXER_ADDRS=localhost:9101,localhost:9102,localhost:9103 ./bin/queryservice
# terminal 5
INDEXER_ADDRS=localhost:9101,localhost:9102,localhost:9103 ./bin/crawler
```

Redis and Postgres are optional locally: the indexer runs fine without
Redis (no result cache) and without Postgres (no durable metadata,
in-memory index only); the crawler runs fine without Postgres (no
resumable crawl log). Every service logs a clear warning and degrades
rather than crashing when a dependency is unreachable.

## Configuration

All configuration is via environment variables (see
`internal/*/config/config.go` for full defaults).

| Variable | Service | Default | Purpose |
|---|---|---|---|
| `CRAWLER_WORKERS` | crawler | 16 | concurrent fetch goroutines |
| `CRAWLER_MAX_DEPTH` | crawler | 3 | max link-following depth from seeds |
| `CRAWLER_RATE_PER_HOST` | crawler | 1.0 | requests/sec per host (token bucket) |
| `CRAWLER_MAX_PAGES_PER_HOST` | crawler | 500 | frontier cap per host |
| `SEEDS_FILE` | crawler | `scripts/seed_urls.txt` | newline-delimited seed URLs |
| `INDEXER_ADDRS` | crawler, queryservice | 3 localhost ports | comma-separated shard gRPC targets |
| `SHARD_ID` | indexer | `shard-0` | this shard's ring identity |
| `REDIS_ADDR` | indexer, queryservice | `localhost:6379` | result cache backend |
| `CACHE_TTL_SECONDS` | indexer, queryservice | 30 / 15 | result cache TTL |
| `POSTGRES_DSN` | crawler, indexer | local dev DSN | durable metadata store |
| `HTTP_ADDR` | queryservice | `:8080` | public search API |
| `FANOUT_TIMEOUT_MS` | queryservice | 2000 | per-query shard fan-out deadline |

## Design notes

**URL frontier & politeness.** The crawler keeps one FIFO queue per
host, scheduled by a min-heap on "next allowed fetch time." A per-host
token-bucket rate limiter (`internal/crawler/ratelimit`) and a cached,
parsed `robots.txt` (`internal/crawler/robots`) both gate what the
frontier hands out, so the crawler can run dozens of workers without
ever bursting a single site.

**Dedup.** Exact duplicates are caught by SHA-256 of normalized page
text; near-duplicates (same content, different boilerplate/ads) are
caught by a 64-bit SimHash over word shingles compared by Hamming
distance (`internal/crawler/dedup`).

**Sharding.** Documents are routed to shards by consistent hashing
(`internal/indexer/hashring`) over the document's SHA-256'd URL, with
150 virtual nodes per shard for even distribution. Adding/removing a
shard only reshuffles ~1/N of the keyspace, not all of it.

**Ranking.** Each shard scores independently with Okapi BM25
(`internal/indexer/bm25`, k1=1.2, b=0.75) against its own local term/doc
statistics. The query gateway does a simple score-sort merge across
shards rather than attempting cross-shard IDF normalization -- a
standard, pragmatic tradeoff in sharded search systems (see
[docs/architecture.md](docs/architecture.md) for the reasoning and its
limitations).

**Caching.** Redis sits at two layers: per-shard (caches a shard's own
Search RPC results, invalidated on new documents) and at the gateway
(caches the merged, ranked response). Both are optional -- a Redis
outage degrades to "always compute," not "always fail."

## Load testing

```bash
pip install -r loadtest/requirements.txt
locust -f loadtest/locustfile.py --host http://localhost:8080
# open http://localhost:8089, or run headless:
locust -f loadtest/locustfile.py --host http://localhost:8080 \
  --headless -u 200 -r 20 -t 5m --csv=loadtest/results/run1
```

The Locust file issues realistic multi-word queries drawn from the
default crawl's topics and flags responses where `shards_ok <
shards_queried` as `DEGRADED` events, so a chaos run's impact shows up
directly in Locust's stats.

## Failure injection

```bash
pip install -r chaos/requirements.txt
python3 chaos/inject.py scenario kill-and-recover --target indexer-1
python3 chaos/inject.py scenario network-partition --target indexer-0 --duration 30
python3 chaos/inject.py scenario pause-resume --target indexer-2 --duration 20
python3 chaos/inject.py monitor --duration 60
```

`chaos/inject.py` drives real `docker kill` / `docker network
disconnect` / `docker pause` against the compose stack and polls the
query gateway throughout, so you can see `shards_ok` drop when a shard
goes down and the gateway keep serving partial results instead of
failing the whole request, then watch it recover.

## Kubernetes

```bash
kubectl apply -k k8s/
kubectl -n search-engine get pods
kubectl -n search-engine port-forward svc/queryservice 8080:8080
```

Indexer shards run as a `StatefulSet` (`k8s/05-indexer.yaml`) behind a
headless Service, so each pod gets a stable network identity
(`indexer-0`, `indexer-1`, `indexer-2`) and its `SHARD_ID` is derived
from its own pod name via the downward API -- scaling the StatefulSet
is the whole story for adding shards (plus updating `INDEXER_ADDRS` in
`k8s/04-configmap.yaml`). The query gateway is a `Deployment` with an
`HorizontalPodAutoscaler` (`k8s/08-hpa.yaml`) on CPU/memory, since it's
stateless. The crawler runs as a single-replica `Deployment` because its
frontier is in-process (see Limitations).

## Monitoring

Every service exposes `/metrics` (Prometheus) and `/healthz`. Key
series: `crawler_urls_processed_total`, `crawler_docs_indexed_total`,
`crawler_frontier_size`, `indexer_search_latency_seconds` (per shard),
`indexer_cache_hits_total`, `queryservice_latency_seconds`,
`queryservice_shard_errors_total`. The provisioned Grafana dashboard
(`monitoring/grafana/dashboards/overview.json`) charts all of these,
including a panel specifically for shard fan-out errors so a chaos run
is visible at a glance.

## Testing

```bash
go build ./...
go vet ./...
```

Core logic (consistent hashing, BM25 scoring, frontier scheduling,
SimHash dedup) is deliberately factored into small, dependency-free
packages (`internal/indexer/hashring`, `internal/indexer/bm25`,
`internal/crawler/frontier`, `internal/crawler/dedup`) specifically so
it's straightforward to unit test in isolation.

## Limitations & next steps

- The crawler's frontier is in-process and single-replica; externalizing
  it into Redis (or a queue) would let the crawler itself scale
  horizontally.
- BM25 statistics (avg doc length, doc frequency) are per-shard, not
  global, so ranking is an approximation of a single global index --
  acceptable at this scale, but worth knowing.
- The shard list is static configuration (`INDEXER_ADDRS`); a production
  system would resolve shard membership dynamically (e.g. via the ring
  members registering themselves in Postgres/etcd) instead of a
  hand-maintained env var.
- No authentication/TLS on gRPC or HTTP -- fine for a local/portfolio
  deployment, not for exposing this publicly as-is.
