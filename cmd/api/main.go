// Command api is the HTTP entrypoint of the event platform. It persists events
// to PostgreSQL; the publisher (not the API) writes to Kafka (design decision D1).
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/zhenisduissekov/go-event-platform/internal/api"
	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/config"
	"github.com/zhenisduissekov/go-event-platform/internal/httpserver"
	"github.com/zhenisduissekov/go-event-platform/internal/observability"
	"github.com/zhenisduissekov/go-event-platform/internal/repository/postgres"
	"github.com/zhenisduissekov/go-event-platform/internal/service"
)

const service_ = "api"

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(service_, ":8080")
	if err != nil {
		os.Stderr.WriteString("config error: " + err.Error() + "\n")
		return err
	}

	log := observability.NewLogger(service_, cfg.LogLevel)
	log.Info("starting", "app_env", cfg.AppEnv, "http_addr", cfg.HTTPAddr)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Apply migrations, then connect the pool. Running migrations from the API on
	// startup keeps local setup to a single command; goose is idempotent.
	if err := postgres.Migrate(ctx, cfg.PostgresDSN); err != nil {
		log.Error("migrations failed", "error", err)
		return err
	}
	log.Info("migrations applied")

	pool, err := postgres.NewPool(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Error("postgres connect failed", "error", err)
		return err
	}
	defer pool.Close()
	repo := postgres.New(pool)

	reg := observability.NewRegistry()
	metrics := observability.NewAPIMetrics(reg)

	svc := service.New(repo, clock.Real{}, cfg.DefaultMaxRetries)
	handler := api.NewHandler(svc, log, metrics)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)
	httpserver.RegisterHealth(mux, map[string]httpserver.ReadyCheck{
		"postgres": repo.Ping,
	}, observability.MetricsHandler(reg))

	srv := httpserver.New(cfg.HTTPAddr, mux, log)
	if err := srv.Run(ctx); err != nil {
		log.Error("server stopped with error", "error", err)
		return err
	}
	log.Info("stopped cleanly")
	return nil
}
