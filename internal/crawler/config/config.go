package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration for the crawler, sourced from
// environment variables so the same binary works unmodified in Docker
// Compose and Kubernetes.
type Config struct {
	SeedsFile        string
	WorkerCount      int
	MaxDepth         int
	UserAgent        string
	RequestTimeout   time.Duration
	RateLimitPerHost float64 // requests/sec per host
	IndexerAddrs     []string
	PostgresDSN      string
	MetricsAddr      string
	MaxPagesPerHost  int
	AllowedSchemes   map[string]bool
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getEnvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getEnvFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

// Load builds a Config from the process environment, applying sane
// defaults for local development.
func Load() *Config {
	indexers := getEnv("INDEXER_ADDRS", "localhost:9101,localhost:9102,localhost:9103")
	cfg := &Config{
		SeedsFile:        getEnv("SEEDS_FILE", "scripts/seed_urls.txt"),
		WorkerCount:      getEnvInt("CRAWLER_WORKERS", 16),
		MaxDepth:         getEnvInt("CRAWLER_MAX_DEPTH", 3),
		UserAgent:        getEnv("CRAWLER_USER_AGENT", "DistributedSearchBot/1.0 (+https://github.com/ABHISHEKSOUNDALGEKAR)"),
		RequestTimeout:   time.Duration(getEnvInt("CRAWLER_TIMEOUT_MS", 8000)) * time.Millisecond,
		RateLimitPerHost: getEnvFloat("CRAWLER_RATE_PER_HOST", 1.0),
		IndexerAddrs:     strings.Split(indexers, ","),
		PostgresDSN:      getEnv("POSTGRES_DSN", "postgres://search:search@localhost:5432/search?sslmode=disable"),
		MetricsAddr:      getEnv("CRAWLER_METRICS_ADDR", ":9201"),
		MaxPagesPerHost:  getEnvInt("CRAWLER_MAX_PAGES_PER_HOST", 500),
		AllowedSchemes:   map[string]bool{"http": true, "https": true},
	}
	return cfg
}
