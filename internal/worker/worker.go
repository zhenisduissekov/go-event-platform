// Package worker consumes events from Kafka and processes them idempotently,
// recording attempts, scheduling retries, and dead-lettering exhausted/permanent
// failures (PLAN.md §6.2, §10, §11).
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/domain"
	"github.com/zhenisduissekov/go-event-platform/internal/handler"
	"github.com/zhenisduissekov/go-event-platform/internal/messaging/kafka"
	"github.com/zhenisduissekov/go-event-platform/internal/observability"
	"github.com/zhenisduissekov/go-event-platform/internal/repository/postgres"
)

// Config parameterises the worker.
type Config struct {
	DLQTopic          string
	WorkerID          string
	ProcessingTimeout time.Duration
}

// Worker processes events from Kafka.
type Worker struct {
	repo     *postgres.Repo
	consumer *kafka.Consumer
	dlq      *kafka.Producer
	registry *handler.Registry
	clk      clock.Clock
	log      *slog.Logger
	metrics  *observability.WorkerMetrics
	cfg      Config
}

// New builds a Worker.
func New(repo *postgres.Repo, consumer *kafka.Consumer, dlq *kafka.Producer, reg *handler.Registry, clk clock.Clock, log *slog.Logger, m *observability.WorkerMetrics, cfg Config) *Worker {
	return &Worker{repo: repo, consumer: consumer, dlq: dlq, registry: reg, clk: clk, log: log, metrics: m, cfg: cfg}
}

// Run polls Kafka until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			w.log.Info("worker stopping")
			return nil
		}
		if err := w.consumer.Poll(ctx, w.handleRecord); err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return nil
			}
			w.log.Error("poll error", "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second): // brief backoff before retrying
			}
		}
	}
}

// handleRecord returns nil when the record may be committed (a durable decision
// was made or the record is safely skippable), and a non-nil error only when the
// record should be redelivered (transient infra failure).
func (w *Worker) handleRecord(ctx context.Context, rec *kgo.Record) error {
	w.metrics.ConsumedTotal.Inc()

	env, err := kafka.ParseEnvelope(rec.Value)
	if err != nil {
		// Poison message: cannot be reprocessed. Skip (commit) and log.
		w.log.Error("undecodable record; skipping", "error", err, "kafka_offset", rec.Offset)
		return nil
	}

	log := w.log.With("event_id", env.EventID, "kafka_topic", rec.Topic,
		"kafka_partition", rec.Partition, "kafka_offset", rec.Offset)

	e, err := w.repo.GetByID(ctx, env.EventID)
	if errors.Is(err, domain.ErrNotFound) {
		log.Warn("event not found; skipping")
		return nil
	}
	if err != nil {
		return err // DB error: redeliver
	}

	if e.Status.IsTerminal() {
		log.Info("event already terminal; skipping", "status", e.Status)
		return nil
	}

	claimed, ok, err := w.repo.ClaimForProcessing(ctx, e.ID, w.cfg.WorkerID, w.clk.Now())
	if err != nil {
		return err
	}
	if !ok {
		// Not in a claimable (queued) state — duplicate delivery or in flight.
		log.Info("event not claimable; skipping", "status", e.Status)
		return nil
	}

	return w.process(ctx, log, claimed)
}

func (w *Worker) process(ctx context.Context, log *slog.Logger, e domain.Event) error {
	w.metrics.InflightEvents.Inc()
	defer w.metrics.InflightEvents.Dec()

	attemptNumber := e.RetryCount + 1
	startedAt := w.clk.Now()

	var hErr error
	if h, ok := w.registry.Get(e.Type); ok {
		pctx, cancel := context.WithTimeout(ctx, w.cfg.ProcessingTimeout)
		t0 := time.Now()
		hErr = h.Handle(pctx, e)
		w.metrics.ProcessDuration.Observe(time.Since(t0).Seconds())
		cancel()
	} else {
		hErr = handler.Permanent("no handler registered for type " + e.Type)
	}
	finishedAt := w.clk.Now()

	if hErr == nil {
		if err := w.repo.MarkProcessed(ctx, e.ID, w.clk.Now()); err != nil {
			return err // redeliver; recovered by stale-processing handling (M9)
		}
		w.recordAttempt(ctx, log, e.ID, attemptNumber, domain.AttemptSucceeded, "", "", startedAt, finishedAt)
		w.metrics.ProcessedTotal.Inc()
		log.Info("event processed", "attempt", attemptNumber, "duration_ms", finishedAt.Sub(startedAt).Milliseconds())
		return nil
	}

	// Failure path.
	w.metrics.FailedTotal.Inc()
	class := classify(hErr)
	w.recordAttempt(ctx, log, e.ID, attemptNumber, domain.AttemptFailed, string(class), hErr.Error(), startedAt, finishedAt)

	decision := domain.DecideRetry(class, e.RetryCount+1, e.MaxRetries)
	if decision.Retry {
		nextAt := w.clk.Now().Add(decision.NextIn)
		if err := w.repo.ScheduleRetry(ctx, e.ID, nextAt, hErr.Error(), w.clk.Now()); err != nil {
			return err
		}
		w.metrics.RetriedTotal.Inc()
		log.Warn("processing failed; retry scheduled",
			"class", class, "attempt", attemptNumber, "next_attempt_at", nextAt, "error", hErr.Error())
		return nil
	}

	// Dead-letter (permanent, or retries exhausted).
	if err := w.repo.MarkDeadLetter(ctx, e.ID, hErr.Error(), w.clk.Now()); err != nil {
		return err
	}
	w.publishDLQ(ctx, log, e, string(class), hErr.Error())
	w.metrics.DeadLetterTotal.Inc()
	log.Error("processing failed; dead-lettered", "class", class, "attempt", attemptNumber, "error", hErr.Error())
	return nil
}

func (w *Worker) publishDLQ(ctx context.Context, log *slog.Logger, e domain.Event, reason, lastErr string) {
	msg := kafka.DLQMessage{
		Envelope:  kafka.EnvelopeFromEvent(e, w.clk.Now()),
		Reason:    reason,
		LastError: lastErr,
		FailedAt:  w.clk.Now(),
	}
	b, err := json.Marshal(msg)
	if err != nil {
		log.Error("marshal dlq message failed", "error", err)
		return
	}
	// The event is already dead_letter in Postgres; the DLQ topic is an audit
	// sink, so a publish failure here is logged but not fatal.
	if err := w.dlq.Publish(ctx, w.cfg.DLQTopic, e.ID.String(), b); err != nil {
		log.Error("publish to DLQ failed", "error", err)
	}
}

func (w *Worker) recordAttempt(ctx context.Context, log *slog.Logger, eventID uuid.UUID, num int, status domain.AttemptStatus, errType, errMsg string, started, finished time.Time) {
	a := domain.Attempt{
		ID:            uuid.New(),
		EventID:       eventID,
		AttemptNumber: num,
		Status:        status,
		StartedAt:     started,
		FinishedAt:    &finished,
		WorkerID:      &w.cfg.WorkerID,
		CreatedAt:     w.clk.Now(),
	}
	if errType != "" {
		a.ErrorType = &errType
	}
	if errMsg != "" {
		a.ErrorMessage = &errMsg
	}
	if err := w.repo.InsertAttempt(ctx, a); err != nil && !errors.Is(err, domain.ErrConflict) {
		log.Error("record attempt failed", "attempt", num, "error", err)
	}
}

func classify(err error) domain.ErrorClass {
	var he *handler.Error
	if errors.As(err, &he) {
		return he.Class
	}
	return domain.ClassTransient // unknown errors are retried
}
