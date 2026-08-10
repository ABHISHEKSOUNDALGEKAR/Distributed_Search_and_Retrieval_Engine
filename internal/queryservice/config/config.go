package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds query-service runtime configuration, sourced from
// environment variables.
type Config struct {
	HTTPAddr      string
	MetricsAddr   string
	IndexerAddrs  []string
	RedisAddr     string
	CacheTTL      time.Duration
	FanoutTimeout time.Duration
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

// Load builds a Config from the process environment.
func Load() *Config {
	indexers := getEnv("INDEXER_ADDRS", "localhost:9101,localhost:9102,localhost:9103")
	return &Config{
		HTTPAddr:      getEnv("HTTP_ADDR", ":8080"),
		MetricsAddr:   getEnv("METRICS_ADDR", ":9202"),
		IndexerAddrs:  strings.Split(indexers, ","),
		RedisAddr:     getEnv("REDIS_ADDR", "localhost:6379"),
		CacheTTL:      time.Duration(getEnvInt("CACHE_TTL_SECONDS", 15)) * time.Second,
		FanoutTimeout: time.Duration(getEnvInt("FANOUT_TIMEOUT_MS", 2000)) * time.Millisecond,
	}
}
