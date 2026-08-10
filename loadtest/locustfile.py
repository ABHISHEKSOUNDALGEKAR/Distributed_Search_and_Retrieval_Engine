"""Locust load test for the query gateway's /search endpoint.

Usage:
    pip install -r loadtest/requirements.txt
    locust -f loadtest/locustfile.py --host http://localhost:8080

Then open http://localhost:8089 to drive the test from Locust's web UI,
or run headless, e.g.:
    locust -f loadtest/locustfile.py --host http://localhost:8080 \
        --headless -u 200 -r 20 -t 5m --csv=loadtest/results/run1

Query terms are drawn from the same topics as the default crawl seeds
(scripts/seed_urls.txt) so a fresh local stack has real hits to serve
instead of empty result sets.
"""

import random

from locust import HttpUser, task, between, events

QUERY_TERMS = [
    "distributed systems",
    "consistent hashing",
    "inverted index",
    "bm25 ranking",
    "web crawler",
    "concurrency goroutines",
    "rate limiting",
    "sharding replication",
    "redis caching",
    "postgresql database",
    "search engine architecture",
    "fault tolerance",
    "load balancing",
    "gRPC service",
    "kubernetes deployment",
]


class SearchUser(HttpUser):
    """Simulates a client repeatedly issuing search queries."""

    wait_time = between(0.2, 1.5)

    @task(10)
    def search(self):
        q = random.choice(QUERY_TERMS)
        k = random.choice([5, 10, 20])
        with self.client.get(
            f"/search?q={q.replace(' ', '+')}&k={k}",
            name="/search",
            catch_response=True,
        ) as resp:
            if resp.status_code != 200:
                resp.failure(f"unexpected status {resp.status_code}")
                return
            try:
                body = resp.json()
            except ValueError:
                resp.failure("response was not valid JSON")
                return
            if body.get("shards_ok", 0) == 0:
                resp.failure("no shards responded (full outage)")
            elif body.get("shards_ok", 0) < body.get("shards_queried", 0):
                # Degraded but not a hard failure -- surfaced as a custom
                # event so it shows up distinctly in the stats, useful
                # when running this during chaos/inject.py.
                events.request.fire(
                    request_type="DEGRADED",
                    name="/search",
                    response_time=resp.elapsed.total_seconds() * 1000,
                    response_length=len(resp.content),
                    exception=None,
                    context={},
                )

    @task(1)
    def healthz(self):
        self.client.get("/healthz", name="/healthz")
