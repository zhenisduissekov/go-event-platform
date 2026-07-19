# Go Event Platform

An event-driven backend that accepts events/jobs over HTTP and processes them
asynchronously through Kafka, with **PostgreSQL as the durable source of truth**.
It demonstrates at-least-once delivery, idempotent consumers, PostgreSQL-backed
retries with backoff, dead-letter handling, scheduled dispatch, structured logs,
Prometheus metrics, and a Grafana dashboard — all runnable locally with one
command.

> **Delivery is at-least-once. Consumers are idempotent. Exactly-once is _not_ claimed.**

See [`PLAN.md`](./PLAN.md) for the original brief and
[`docs/MILESTONE-0-DESIGN-REVIEW.md`](./docs/MILESTONE-0-DESIGN-REVIEW.md) +
[`docs/ADR.md`](./docs/ADR.md) for the design decisions and trade-offs.

## Architecture

```
                 ┌─────────┐   writes (source of truth)   ┌────────────┐
   HTTP client ─▶│   api   │─────────────────────────────▶│ PostgreSQL │
                 └─────────┘                               └─────┬──────┘
                                                    polls due ▲  │
                                                    work      │  ▼
                                              ┌───────────────┴──────┐  publish   ┌───────────────┐
                                              │      publisher       │───────────▶│ Kafka         │
                                              │  (sole Kafka writer) │            │ events.main   │
                                              └──────────────────────┘            └───────┬───────┘
                                                    ▲  updates status                      │ consume
                                                    │  (retry/processed/DLQ)               ▼
                                                    │                              ┌───────────────┐
                                                    └──────────────────────────── │    worker     │
                                                                                   └───────┬───────┘
                                                                                exhausted/ │
                                                                                permanent  ▼
                                                                                   Kafka events.dlq
```

**Key design decision (D1):** the **publisher is the sole writer to Kafka**. The
API only writes PostgreSQL, so it stays available even when Kafka is down, and
the unavoidable dual-write gap lives in exactly one place — a natural on-ramp to
a transactional outbox later. Full rationale in [`docs/ADR.md`](./docs/ADR.md).

### Event lifecycle

```
scheduled ─▶ pending_publish ─▶ queued ─▶ processing ─▶ processed        (terminal)
   │  (due)                                    │
   │                                           ├─▶ retry_scheduled ─▶ pending_publish (loop)
   └─▶ cancelled (terminal)                    └─▶ dead_letter          (terminal)
```

Immediate events start as `scheduled` with `scheduled_at = now`; future events
wait until due. The publisher claims due work with `FOR UPDATE SKIP LOCKED`.

## Services

| Binary          | Host port | Role                                                     |
|-----------------|-----------|----------------------------------------------------------|
| `cmd/api`       | 8088      | HTTP API: validate, persist, idempotency, status, cancel |
| `cmd/publisher` | 8081      | Sole Kafka producer; drains due scheduled/pending/retry  |
| `cmd/worker`    | 8082      | Kafka consumer; idempotent processing, retries, DLQ      |

Each service exposes `/health/live`, `/health/ready`, `/metrics`.

## Requirements

- Go 1.25+
- Docker + Docker Compose v2

## Quick start

```bash
# Build and start the full stack (Postgres, Kafka, Kafka UI, services, Prometheus, Grafana)
make up          # == docker compose up --build

# In another terminal, run the end-to-end smoke test (10 checks)
make smoke
```

> If your host already runs Postgres on 5432 or something on 8080, this project
> maps to **5433** and **8088** to avoid collisions.

### What you can look at

| URL | What |
|-----|------|
| <http://localhost:8088/health/ready> | API readiness (checks Postgres) |
| <http://localhost:8088/events> | List events (after creating some) |
| <http://localhost:3000> | **Grafana** dashboard "Event Platform" (anonymous access) |
| <http://localhost:9090> | Prometheus |
| <http://localhost:8085> | Kafka UI — inspect `events.main` / `events.dlq` |

## Try it (curl)

```bash
API=http://localhost:8088

# Create an immediate event
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"alice@example.com","subject":"Welcome"}}'

# Fetch status / attempt history (use the id from above)
curl -s $API/events/<id>
curl -s $API/events/<id>/attempts

# Idempotent create (repeat with the same header → same event)
curl -s -X POST $API/events -H 'Idempotency-Key: order-42' \
  -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"a@b.c"}}'

# Force a transient failure that retries (5s) then succeeds
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"c@x.io","fail":"transient","fail_times":1}}'

# Force a permanent failure → dead_letter
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"d@x.io","fail":"permanent"}}'

# Schedule for the future, then cancel it
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"g@x.io"},"scheduled_at":"2030-01-01T00:00:00Z"}'
curl -s -X POST $API/events/<id>/cancel
```

The `email.notification` payload supports test hooks so the demo can exercise
every path without a real mail provider: `fail` (`transient`|`permanent`),
`fail_times` (fail the first N attempts), `sleep_ms` (simulated work).

## API

```
POST   /events                 create an event (optional Idempotency-Key header)
GET    /events/{id}            fetch one event
GET    /events                 list (?status=&type=&limit=&offset=)
POST   /events/{id}/cancel     cancel a scheduled/retry_scheduled event
GET    /events/{id}/attempts   processing history
GET    /health/live | ready    health probes
GET    /metrics                Prometheus metrics
```

## Testing

```bash
make test              # unit tests (fast, no Docker)
make test-integration  # repository tests against a throwaway Postgres (testcontainers)
go test -race ./...    # race detector
make smoke             # end-to-end against the running stack
```

## Configuration

Environment variables (see [`.env.example`](./.env.example)); config is validated
at startup and fails fast. Key ones: `POSTGRES_DSN`, `KAFKA_BROKERS`,
`SCHEDULER_INTERVAL`, `DEFAULT_MAX_RETRIES`, `PROCESSING_TIMEOUT`.

Retry policy (default): max 3 retries, backoff `5s → 30s → 2m`.

## Known trade-offs

- **Dual-write gap** (DB → Kafka): a publisher crash between publishing and
  marking `queued` can republish a record → duplicate delivery, tolerated by the
  idempotent worker. Upgrade path: transactional outbox (deferred).
- **Polling scheduler**: up to `SCHEDULER_INTERVAL` latency on due events.
- **`events.dlq` is write-only** (audit sink); no automated reprocessing in the MVP.
- **Stuck `processing`** if a worker dies mid-flight is recovered only in a later
  milestone (documented in the design review).

## Repository layout

```
cmd/            api, publisher, worker entrypoints
internal/
  api/          HTTP handlers, middleware, error mapping
  service/      event use-cases (create/idempotency/cancel)
  domain/       event aggregate, status machine, retry rules
  repository/postgres/  pgx queries, SKIP LOCKED claiming, migrations runner
  messaging/kafka/      envelope + franz-go producer/consumer
  publisher/    the due-work drain loop
  worker/       consume → claim → handle → retry/DLQ
  handler/      handler interface + simulated email.notification
  observability/ slog + Prometheus metrics
  httpserver/   graceful server + health/metrics
  clock/        injectable time source
migrations/     goose SQL migrations (embedded)
deployments/    prometheus + grafana provisioning
scripts/        smoke.sh
docs/           design review, ADRs, demo
```
# -go-event-platform
