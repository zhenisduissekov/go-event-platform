// Command publisher is the sole writer to Kafka's main topic (design decision D1).
// It drains due scheduled events, pending_publish rows, and due retries.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/config"
	"github.com/zhenisduissekov/go-event-platform/internal/httpserver"
	"github.com/zhenisduissekov/go-event-platform/internal/messaging/kafka"
	"github.com/zhenisduissekov/go-event-platform/internal/observability"
	"github.com/zhenisduissekov/go-event-platform/internal/publisher"
	"github.com/zhenisduissekov/go-event-platform/internal/repository/postgres"
)

const service = "publisher"

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(service, ":8081")
	if err != nil {
		os.Stderr.WriteString("config error: " + err.Error() + "\n")
		return err
	}

	log := observability.NewLogger(service, cfg.LogLevel)
	log.Info("starting", "app_env", cfg.AppEnv, "http_addr", cfg.HTTPAddr,
		"scheduler_interval", cfg.SchedulerInterval.String(), "batch_size", cfg.SchedulerBatchSize)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Error("postgres connect failed", "error", err)
		return err
	}
	defer pool.Close()
	repo := postgres.New(pool)

	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Error("kafka producer failed", "error", err)
		return err
	}
	defer producer.Close()

	reg := observability.NewRegistry()
	metrics := observability.NewPublisherMetrics(reg)

	pub := publisher.New(repo, producer, clock.Real{}, log, metrics, publisher.Config{
		Topic:            cfg.KafkaTopicMain,
		BatchSize:        cfg.SchedulerBatchSize,
		Interval:         cfg.SchedulerInterval,
		StaleLockTimeout: cfg.SchedulerStaleLockTimeout,
		WorkerID:         cfg.WorkerID,
	})

	mux := httpserver.NewMux(map[string]httpserver.ReadyCheck{
		"postgres": repo.Ping,
		"kafka":    producer.Ping,
	}, observability.MetricsHandler(reg))
	srv := httpserver.New(cfg.HTTPAddr, mux, log)

	errCh := make(chan error, 2)
	go func() { errCh <- srv.Run(ctx) }()
	go func() { errCh <- pub.Run(ctx) }()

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
