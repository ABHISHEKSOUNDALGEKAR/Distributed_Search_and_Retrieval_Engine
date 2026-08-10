// Package postgres provides the durable metadata layer backing the
// crawler and indexer: crawl history, document metadata, and shard
// bookkeeping. The hot-path inverted index itself lives in memory in the
// indexer process; Postgres is the system of record for everything that
// needs to survive a restart or be audited.
package postgres

import (
	"context"
	_ "embed"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations.sql
var migrationSQL string

// Store wraps a pgx connection pool with the queries the crawler and
// indexer need.
type Store struct {
	pool *pgxpool.Pool
}

// Connect opens a connection pool against dsn and pings it to fail fast
// if Postgres isn't reachable.
func Connect(ctx context.Context, dsn string) (*Store, error) {
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(pingCtx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Close releases all pooled connections.
func (s *Store) Close() {
	s.pool.Close()
}

// Migrate applies the embedded schema. It is safe to call on every
// startup: every statement is guarded with IF NOT EXISTS.
func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, migrationSQL)
	return err
}

// RecordFetch logs one crawl attempt (used by the crawler pipeline).
func (s *Store) RecordFetch(ctx context.Context, url string, depth int, statusCode int, fetchErr string) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO crawl_log (url, depth, status_code, fetch_error) VALUES ($1, $2, $3, $4)`,
		url, depth, statusCode, fetchErr,
	)
	return err
}

// DocumentMeta is the durable record for a single indexed document.
type DocumentMeta struct {
	ID          string
	URL         string
	Title       string
	ContentHash string
	ShardID     string
	FetchedAt   time.Time
}

// UpsertDocument records (or updates) a document's durable metadata.
// Called by the indexer after it accepts a document into its in-memory
// index, so Postgres always reflects what's actually searchable.
func (s *Store) UpsertDocument(ctx context.Context, d DocumentMeta) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO documents (id, url, title, content_hash, shard_id, fetched_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (id) DO UPDATE SET
			title = EXCLUDED.title,
			content_hash = EXCLUDED.content_hash,
			shard_id = EXCLUDED.shard_id,
			fetched_at = EXCLUDED.fetched_at,
			indexed_at = now()
	`, d.ID, d.URL, d.Title, d.ContentHash, d.ShardID, d.FetchedAt)
	return err
}

// UpdateShardStats upserts a shard's last-known doc count, used by the
// monitoring/admin surface to show per-shard index size.
func (s *Store) UpdateShardStats(ctx context.Context, shardID, address string, docCount int64) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO shards (id, address, doc_count)
		VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET
			address = EXCLUDED.address,
			doc_count = EXCLUDED.doc_count,
			updated_at = now()
	`, shardID, address, docCount)
	return err
}
