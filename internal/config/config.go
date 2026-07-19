// Package config loads and validates service configuration from environment
// variables. Configuration is read once at startup; invalid configuration fails
// fast (see PLAN.md §16).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds settings shared by all binaries. Dependency-specific fields
// (Postgres, Kafka) are parsed now but only consumed in later milestones.
type Config struct {
	AppEnv   string // e.g. "local", "prod"
	LogLevel string // debug|info|warn|error

	// HTTPAddr is where this service exposes health + metrics endpoints.
	HTTPAddr string

	// Dependencies — parsed now, wired in later milestones.
	PostgresDSN        string
	KafkaBrokers       []string
	KafkaTopicMain     string
	KafkaTopicDLQ      string
	KafkaConsumerGroup string

	// Publisher (scheduling) settings.
	SchedulerInterval         time.Duration
	SchedulerBatchSize        int
	SchedulerStaleLockTimeout time.Duration

	// Worker settings.
	WorkerConcurrency int
	WorkerID          string
	ProcessingTimeout time.Duration

	DefaultMaxRetries int
}

var validLogLevels = map[string]bool{
	"debug": true, "info": true, "warn": true, "error": true,
}

// Load reads configuration for the given service. The service name selects the
// per-service HTTP address env var (e.g. service "api" reads API_HTTP_ADDR),
// falling back to defaultHTTPAddr. It returns an error on invalid values so the
// caller can fail fast.
func Load(service, defaultHTTPAddr string) (Config, error) {
	c := Config{
		AppEnv:   getenv("APP_ENV", "local"),
		LogLevel: strings.ToLower(getenv("LOG_LEVEL", "info")),

		HTTPAddr: getenv(strings.ToUpper(service)+"_HTTP_ADDR", defaultHTTPAddr),

		PostgresDSN:        getenv("POSTGRES_DSN", "postgres://events:events@localhost:5432/events?sslmode=disable"),
		KafkaBrokers:       splitAndTrim(getenv("KAFKA_BROKERS", "localhost:9092")),
		KafkaTopicMain:     getenv("KAFKA_TOPIC_MAIN", "events.main"),
		KafkaTopicDLQ:      getenv("KAFKA_TOPIC_DLQ", "events.dlq"),
		KafkaConsumerGroup: getenv("KAFKA_CONSUMER_GROUP", "events-worker"),

		WorkerID: getenv("WORKER_ID", service),
	}

	var err error
	if c.SchedulerInterval, err = getdur("SCHEDULER_INTERVAL", 3*time.Second); err != nil {
		return Config{}, err
	}
	if c.SchedulerBatchSize, err = getint("SCHEDULER_BATCH_SIZE", 50); err != nil {
		return Config{}, err
	}
	if c.SchedulerStaleLockTimeout, err = getdur("SCHEDULER_STALE_LOCK_TIMEOUT", time.Minute); err != nil {
		return Config{}, err
	}
	if c.WorkerConcurrency, err = getint("WORKER_CONCURRENCY", 4); err != nil {
		return Config{}, err
	}
	if c.ProcessingTimeout, err = getdur("PROCESSING_TIMEOUT", 30*time.Second); err != nil {
		return Config{}, err
	}
	if c.DefaultMaxRetries, err = getint("DEFAULT_MAX_RETRIES", 3); err != nil {
		return Config{}, err
	}

	if err := c.validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) validate() error {
	if !validLogLevels[c.LogLevel] {
		return fmt.Errorf("config: invalid LOG_LEVEL %q (want debug|info|warn|error)", c.LogLevel)
	}
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("config: HTTP address must not be empty")
	}
	if c.PostgresDSN == "" {
		return fmt.Errorf("config: POSTGRES_DSN must not be empty")
	}
	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("config: KAFKA_BROKERS must not be empty")
	}
	if c.SchedulerBatchSize <= 0 {
		return fmt.Errorf("config: SCHEDULER_BATCH_SIZE must be > 0, got %d", c.SchedulerBatchSize)
	}
	if c.WorkerConcurrency <= 0 {
		return fmt.Errorf("config: WORKER_CONCURRENCY must be > 0, got %d", c.WorkerConcurrency)
	}
	if c.DefaultMaxRetries < 0 {
		return fmt.Errorf("config: DEFAULT_MAX_RETRIES must be >= 0, got %d", c.DefaultMaxRetries)
	}
	return nil
}

func getenv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func getint(key string, def int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be an integer, got %q", key, v)
	}
	return n, nil
}

func getdur(key string, def time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a duration (e.g. 3s), got %q", key, v)
	}
	return d, nil
}

func splitAndTrim(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
