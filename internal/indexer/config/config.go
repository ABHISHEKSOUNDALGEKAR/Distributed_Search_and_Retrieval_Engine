package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds indexer runtime configuration, sourced from environment
// variables.
type Config struct {
	ShardID     string
	GRPCAddr    string
	MetricsAddr string
	RedisAddr   string
	CacheTTL    time.Duration
	PostgresDSN string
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
	return &Config{
		ShardID:     getEnv("SHARD_ID", "shard-0"),
		GRPCAddr:    getEnv("GRPC_ADDR", ":9101"),
		MetricsAddr: getEnv("METRICS_ADDR", ":9201"),
		RedisAddr:   getEnv("REDIS_ADDR", "localhost:6379"),
		CacheTTL:    time.Duration(getEnvInt("CACHE_TTL_SECONDS", 30)) * time.Second,
		PostgresDSN: getEnv("POSTGRES_DSN", "postgres://search:search@localhost:5432/search?sslmode=disable"),
	}
}
