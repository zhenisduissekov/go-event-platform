// Command worker consumes events from Kafka and processes them idempotently.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/config"
	"github.com/zhenisduissekov/go-event-platform/internal/handler"
	"github.com/zhenisduissekov/go-event-platform/internal/httpserver"
	"github.com/zhenisduissekov/go-event-platform/internal/messaging/kafka"
	"github.com/zhenisduissekov/go-event-platform/internal/observability"
	"github.com/zhenisduissekov/go-event-platform/internal/repository/postgres"
	"github.com/zhenisduissekov/go-event-platform/internal/worker"
)

const service = "worker"

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(service, ":8082")
	if err != nil {
		os.Stderr.WriteString("config error: " + err.Error() + "\n")
		return err
	}

	log := observability.NewLogger(service, cfg.LogLevel)
	log.Info("starting", "app_env", cfg.AppEnv, "http_addr", cfg.HTTPAddr,
		"worker_id", cfg.WorkerID, "concurrency", cfg.WorkerConcurrency)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Error("postgres connect failed", "error", err)
		return err
	}
	defer pool.Close()
	repo := postgres.New(pool)

	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaConsumerGroup, cfg.KafkaTopicMain)
	if err != nil {
		log.Error("kafka consumer failed", "error", err)
		return err
	}
	defer consumer.Close()

	dlqProducer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Error("kafka dlq producer failed", "error", err)
		return err
	}
	defer dlqProducer.Close()

	reg := observability.NewRegistry()
	metrics := observability.NewWorkerMetrics(reg)

	registry := handler.NewRegistry()
	registry.Register("email.notification", handler.NewEmailHandler(log))

	wrk := worker.New(repo, consumer, dlqProducer, registry, clock.Real{}, log, metrics, worker.Config{
		DLQTopic:          cfg.KafkaTopicDLQ,
		WorkerID:          cfg.WorkerID,
		ProcessingTimeout: cfg.ProcessingTimeout,
	})

	mux := httpserver.NewMux(map[string]httpserver.ReadyCheck{
		"postgres": repo.Ping,
		"kafka":    consumer.Ping,
	}, observability.MetricsHandler(reg))
	srv := httpserver.New(cfg.HTTPAddr, mux, log)

	errCh := make(chan error, 2)
	go func() { errCh <- srv.Run(ctx) }()
	go func() { errCh <- wrk.Run(ctx) }()

	<-ctx.Done()
	err1 := <-errCh
	err2 := <-errCh
	if err1 != nil {
		return err1
	}
	if err2 != nil {
		return err2
	}
	log.Info("stopped cleanly")
	return nil
}
