// Package publisher is the sole writer to the Kafka main topic. It polls
// PostgreSQL for due work, publishes it, and marks it queued (design decision D1;
// PLAN.md §12).
package publisher

import (
	"context"
	"log/slog"
	"time"

	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/domain"
	"github.com/zhenisduissekov/go-event-platform/internal/messaging/kafka"
	"github.com/zhenisduissekov/go-event-platform/internal/observability"
	"github.com/zhenisduissekov/go-event-platform/internal/repository/postgres"
)

// Config parameterises the publisher loop.
type Config struct {
	Topic            string
	BatchSize        int
	Interval         time.Duration
	StaleLockTimeout time.Duration
	WorkerID         string
}

// Publisher drains due events to Kafka.
type Publisher struct {
	repo     *postgres.Repo
	producer *kafka.Producer
	clk      clock.Clock
	log      *slog.Logger
	metrics  *observability.PublisherMetrics
	cfg      Config
}

// New builds a Publisher.
func New(repo *postgres.Repo, producer *kafka.Producer, clk clock.Clock, log *slog.Logger, m *observability.PublisherMetrics, cfg Config) *Publisher {
	return &Publisher{repo: repo, producer: producer, clk: clk, log: log, metrics: m, cfg: cfg}
}

// Run scans on an interval until ctx is cancelled.
func (p *Publisher) Run(ctx context.Context) error {
	t := time.NewTicker(p.cfg.Interval)
	defer t.Stop()

	p.scan(ctx) // scan immediately on startup
	for {
		select {
		case <-ctx.Done():
			p.log.Info("publisher stopping")
			return nil
		case <-t.C:
			p.scan(ctx)
		}
	}
}

func (p *Publisher) scan(ctx context.Context) {
	start := time.Now()
	p.metrics.ScansTotal.Inc()
	defer func() { p.metrics.ScanDuration.Observe(time.Since(start).Seconds()) }()

	now := p.clk.Now()
	events, err := p.repo.ClaimDueForPublish(ctx, p.cfg.WorkerID, p.cfg.BatchSize, now, p.cfg.StaleLockTimeout)
	if err != nil {
		p.log.Error("claim due for publish failed", "error", err)
		return
	}
	if len(events) == 0 {
		return
	}
	p.metrics.DueEventsTotal.Add(float64(len(events)))
	p.log.Info("claimed due events", "count", len(events))

	for _, e := range events {
		p.publishOne(ctx, e)
	}
}

func (p *Publisher) publishOne(ctx context.Context, e domain.Event) {
	env := kafka.EnvelopeFromEvent(e, p.clk.Now())
	val, err := env.Marshal()
	if err != nil {
		p.log.Error("marshal envelope failed", "event_id", e.ID, "error", err)
		return
	}

	if err := p.producer.Publish(ctx, p.cfg.Topic, e.ID.String(), val); err != nil {
		// Leave the row pending_publish; stale-lock recovery will retry it.
		p.metrics.PublishFailedTotal.Inc()
		p.log.Error("publish failed", "event_id", e.ID, "error", err)
		return
	}

	if err := p.repo.MarkQueued(ctx, e.ID, p.clk.Now()); err != nil {
		// Published but not marked queued: after the stale timeout it will be
		// re-published (a duplicate the worker tolerates — at-least-once).
		p.log.Warn("published but mark-queued failed (will recover)", "event_id", e.ID, "error", err)
		return
	}

	p.metrics.PublishedTotal.Inc()
	p.log.Info("event published",
		"event_id", e.ID, "event_type", e.Type, "kafka_topic", p.cfg.Topic, "attempt", env.Attempt)
}
