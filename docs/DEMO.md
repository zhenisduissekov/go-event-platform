# Demo & Interview Guide

A 5–10 minute walkthrough that shows the platform working and gives talking
points for each design decision.

## 0. Start the stack

```bash
make up          # build + start everything
make smoke       # 10 automated end-to-end checks (optional but convincing)
```

Open these tabs:
- Grafana dashboard: <http://localhost:3000> → "Event Platform"
- Kafka UI: <http://localhost:8085> (watch `events.main`, `events.dlq`)

## 1. Happy path (at-least-once, async)

```bash
API=http://localhost:8088
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"alice@example.com","subject":"Welcome"}}'
```

Poll `GET /events/<id>`: `scheduled → pending_publish → queued → processing →
processed`. Show the attempt in `GET /events/<id>/attempts`.

> **Talking point:** the API only writes Postgres and returns immediately; the
> publisher (sole Kafka writer) picks up due work on its next scan.

## 2. Idempotency

```bash
curl -s -X POST $API/events -H 'Idempotency-Key: demo-1' \
  -H 'Content-Type: application/json' -d '{"type":"email.notification","payload":{"to":"a@b.c"}}'
# run again with the same header → identical id, no duplicate
```

> **Talking point:** partial unique index on `(type, idempotency_key)`; races are
> resolved by the DB, not the app.

## 3. Transient failure → retry → success

```bash
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"c@x.io","fail":"transient","fail_times":1}}'
```

Attempt 1 fails → `retry_scheduled` (next attempt in 5s) → publisher republishes
→ attempt 2 succeeds → `processed`, `retry_count = 1`, two rows in attempts.

> **Talking point:** retries are PostgreSQL-scheduled and fully queryable; no
> sleeping inside the consumer.

## 4. Permanent failure → dead-letter

```bash
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"d@x.io","fail":"permanent"}}'
```

Goes straight to `dead_letter`; a record appears on `events.dlq` in Kafka UI.

## 5. Retry exhaustion → dead-letter

```bash
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"e@x.io","fail":"transient","fail_times":99},"max_retries":1}'
```

Retries until the budget is exhausted, then `dead_letter`.

## 6. Scheduling + cancellation

```bash
# Due in the future → stays `scheduled`
curl -s -X POST $API/events -H 'Content-Type: application/json' \
  -d '{"type":"email.notification","payload":{"to":"f@x.io"},"scheduled_at":"2030-01-01T00:00:00Z"}'
# Cancel it
curl -s -X POST $API/events/<id>/cancel   # → cancelled
```

> **Talking point:** cancellation is only allowed before a row reaches Kafka
> (`scheduled`/`retry_scheduled`); anything later returns 409.

## 7. Observability

- Grafana: created/processed/retried/dead-lettered counters, throughput,
  processing p95, publisher activity, in-flight gauge.
- Prometheus: `events_processed_total`, `events_retried_total`,
  `events_dead_letter_total`, `scheduler_published_total`, etc.
- Logs are structured JSON with `event_id`, `kafka_offset`, `attempt`, `duration_ms`.

## Failure modes to mention

| Failure | Behaviour |
|--------|-----------|
| Kafka down | API keeps accepting events (writes Postgres); publisher retries when Kafka returns |
| Publisher crash mid-publish | Stale `pending_publish` recovered after timeout; possible duplicate → idempotent worker absorbs it |
| Worker crash mid-process | Offset not committed → redelivered; `processing` recovery is a documented follow-up |
| Duplicate Kafka delivery | Atomic `queued → processing` claim ensures single processing |

## One-paragraph summary

> A Go event platform where PostgreSQL is the source of truth and Kafka provides
> at-least-once delivery. A single publisher drains due work (immediate,
> scheduled, and retries) using `SKIP LOCKED`; an idempotent worker processes it,
> records every attempt, retries transient failures with backoff, and
> dead-letters permanent/exhausted ones. Fully observable via Prometheus/Grafana,
> runnable with `make up`, and honest about its at-least-once (not exactly-once)
> guarantees.
