-- Initial schema for the distributed search & retrieval engine.
--
-- documents holds durable metadata for every page that made it past
-- dedup and was accepted by a shard; the shard's in-memory inverted
-- index is the hot path for scoring, this table is the system of
-- record used for rebuilds, auditing, and the admin UI.
CREATE TABLE IF NOT EXISTS documents (
    id            TEXT PRIMARY KEY,
    url           TEXT NOT NULL UNIQUE,
    title         TEXT NOT NULL DEFAULT '',
    content_hash  TEXT NOT NULL,
    shard_id      TEXT NOT NULL,
    fetched_at    TIMESTAMPTZ NOT NULL,
    indexed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_documents_shard_id ON documents (shard_id);
CREATE INDEX IF NOT EXISTS idx_documents_content_hash ON documents (content_hash);

-- crawl_log records every fetch attempt (success or failure) so a crawl
-- can be resumed or audited without re-fetching everything.
CREATE TABLE IF NOT EXISTS crawl_log (
    id           BIGSERIAL PRIMARY KEY,
    url          TEXT NOT NULL,
    depth        INT NOT NULL DEFAULT 0,
    status_code  INT NOT NULL DEFAULT 0,
    fetch_error  TEXT NOT NULL DEFAULT '',
    crawled_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_crawl_log_url ON crawl_log (url);
CREATE INDEX IF NOT EXISTS idx_crawl_log_crawled_at ON crawl_log (crawled_at);

-- shards tracks the consistent-hash ring membership and last-known doc
-- counts, primarily for the admin/monitoring surface.
CREATE TABLE IF NOT EXISTS shards (
    id          TEXT PRIMARY KEY,
    address     TEXT NOT NULL,
    doc_count   BIGINT NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
