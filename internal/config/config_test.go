package config

import (
	"testing"
	"time"
)

func TestLoad_Defaults(t *testing.T) {
	// t.Setenv clears env between tests and restores afterward.
	t.Setenv("APP_ENV", "")
	c, err := Load("api", ":8080")
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if c.AppEnv != "local" {
		t.Errorf("AppEnv = %q, want local", c.AppEnv)
	}
	if c.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want info", c.LogLevel)
	}
	if c.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", c.HTTPAddr)
	}
	if c.SchedulerInterval != 3*time.Second {
		t.Errorf("SchedulerInterval = %v, want 3s", c.SchedulerInterval)
	}
	if c.DefaultMaxRetries != 3 {
		t.Errorf("DefaultMaxRetries = %d, want 3", c.DefaultMaxRetries)
	}
}

func TestLoad_PerServiceHTTPAddr(t *testing.T) {
	t.Setenv("WORKER_HTTP_ADDR", ":9090")
	c, err := Load("worker", ":8082")
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if c.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q, want :9090 (from WORKER_HTTP_ADDR)", c.HTTPAddr)
	}
}

func TestLoad_InvalidLogLevel(t *testing.T) {
	t.Setenv("LOG_LEVEL", "verbose")
	if _, err := Load("api", ":8080"); err == nil {
		t.Fatal("expected error for invalid LOG_LEVEL, got nil")
	}
}

func TestLoad_InvalidDuration(t *testing.T) {
	t.Setenv("SCHEDULER_INTERVAL", "soon")
	if _, err := Load("publisher", ":8081"); err == nil {
		t.Fatal("expected error for invalid SCHEDULER_INTERVAL, got nil")
	}
}

func TestLoad_KafkaBrokersSplit(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "a:9092, b:9092 ,c:9092")
	c, err := Load("worker", ":8082")
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	want := []string{"a:9092", "b:9092", "c:9092"}
	if len(c.KafkaBrokers) != len(want) {
		t.Fatalf("KafkaBrokers = %v, want %v", c.KafkaBrokers, want)
	}
	for i := range want {
		if c.KafkaBrokers[i] != want[i] {
			t.Errorf("KafkaBrokers[%d] = %q, want %q", i, c.KafkaBrokers[i], want[i])
		}
	}
}
