# Milestone 0 — Design Review

Status: **AWAITING OWNER APPROVAL** · No product code written.

This document reviews `PLAN.md` for contradictions, unnecessary complexity, and
missing decisions, then proposes a refined, in-scope design. It follows the
Milestone 0 deliverables listed in PLAN.md §29.

---

## 1. Repository state

Empty except for `PLAN.md`. No Go module, no code. Nothing to reconcile against.

Toolchain available on this machine: Go up to 1.24 (multiple SDKs under
`~/go`), Docker present. Location chosen: `~/CascadeProjects/go-event-platform`.
Proposed module path: `github.com/zhenisduissekov/go-event-platform` (portfolio-ready;
independent of on-disk location).

---

## 2. Contradictions & issues found in PLAN.md

Ranked by how much they affect the build.

### C1 — Who publishes immediate events? (biggest open design tension)
The plan describes **two producers** without resolving the boundary:
- §2 flow: "Immediate events are queued for publication to Kafka" (by the API?).
- Milestone 4: "immediate event publication" — producer unspecified.
- Milestone 7: scheduler publishes scheduled + retry events.
- §27 Q5 explicitly asks whether the API returns after DB or after Kafka publish.

Two coherent designs exist:
- **(A) Two producers.** API publishes immediate events directly to Kafka;
  scheduler publishes future + retry events. Matches the plan's milestone order
  (end-to-end flow demoable at M5 without the scheduler).
- **(B) Single producer / "outbox-lite".** API only writes PostgreSQL
  (immediate → `pending_publish`, future → `scheduled`). One **publisher** loop
  is the sole writer to `events.main`, draining due `scheduled`, all
  `pending_publish`, and due retries. API never touches Kafka.

**Recommendation: (B).** One place that writes to Kafka = one place the
dual-write gap lives, one natural upgrade path to a real transactional outbox
(§24), and the API stays available even when Kafka is down. Cost: the publisher
must exist before anything flows end-to-end, so Milestone 4 ("Kafka
publication") and Milestone 7 ("Scheduler") effectively merge into one
"publisher" milestone. This is a milestone-ordering change, so it needs owner
sign-off. **Decision D1 below.**

### C2 — Full vs simplified state machine disagree
§7's full transition table routes `retry_scheduled -> pending_publish -> queued`,
while the simplified diagram (lines 344–348) shows `retry_scheduled -> queued`
and omits `pending_publish` and `failed` entirely. Pick one canonical machine.
Proposed canonical machine in §4 below.

### C3 — `failed` status is ill-defined / likely redundant
`failed` only appears as a publish-failure state (`pending_publish -> failed`),
but §12 line 598 says publish failures are **recovered from `pending_publish`**
by the scheduler, never moved to `failed`. So nothing enters `failed` in the
MVP flow. **Recommendation: drop `failed` for the MVP.** Publish failures stay
`pending_publish` (retried by the publisher); processing failures use
`retry_scheduled` / `dead_letter`.

### C4 — `events.retry` topic contradicts the chosen retry strategy
§6.4 lists an `events.retry` topic, but §11 (preferred) and §28 (default) both
choose **PostgreSQL-backed retry** where the scheduler republishes to
`events.main`. The retry topic would then be unused. **Recommendation: drop
`events.retry` for the MVP.** Topics reduce to `events.main` and `events.dlq`.

### C5 — `events.dlq` is write-only in the MVP
Nothing consumes `events.dlq` (the `dlq-worker` is optional, §5). That's fine as
an audit/demonstration sink, but it should be stated explicitly, and DLQ status
+ history must be queryable via the API (they already are, via event status +
attempts). **Recommendation: keep `events.dlq` as write-only; omit `dlq-worker`
binary for the MVP.**

### C6 — Cancellation semantics waffle
§7/§14 allow cancelling `queued` events "if safe / if supported" — this is racy
once a record is in Kafka. **Recommendation: allow cancel only from `scheduled`
and `retry_scheduled`** (states not yet in Kafka). Cancelling `queued`/
`processing` returns `409 Conflict`. The worker also re-checks status on load,
so a late cancel of an in-flight event is simply ignored.

### C7 — Envelope `attempt` vs DB `retry_count`
The Kafka envelope carries `attempt`, but the worker reloads state from
PostgreSQL (the source of truth). **Recommendation: DB is authoritative** —
`attempt_number = retry_count + 1` computed at claim time; the envelope
`attempt` is informational/logging only.

### C8 — Per-binary health/metrics addresses
§15 says worker and scheduler expose their own health ports, but §16 config has a
single `METRICS_ADDR`. **Recommendation: each binary reads its own
`HTTP_ADDR`/`METRICS_ADDR`** from env (distinct per container in compose).

### Minor
- "One consumer group" (§24) vs a separate DLQ worker (§5): resolved by C5
  (no DLQ worker in MVP).
- §17 leaves migration tool unchosen (goose vs golang-migrate): pick one (D4).

---

## 3. Final component list (MVP)

| Binary          | Role                                                        |
|-----------------|-------------------------------------------------------------|
| `cmd/api`       | HTTP API: validate, persist, idempotency, status, cancel    |
| `cmd/publisher` | Sole Kafka producer: drains due `scheduled` + `pending_publish` + due `retry_scheduled` to `events.main` (design B). *If design A is chosen, this becomes `cmd/scheduler` and the API also produces.* |
| `cmd/worker`    | Kafka consumer: claim, handle, record attempt, retry/DLQ    |

Deferred (not in MVP): `cmd/dlq-worker`, `POST /events/{id}/retry`,
`events.processed` topic, transactional outbox, tracing.

Infra (docker-compose): `postgres`, `kafka` (single KRaft broker), `api`,
`publisher`, `worker`, `prometheus`, `grafana`, optional `kafka-ui`.

---

## 4. Canonical event state machine (MVP)

```
scheduled ───────────────► pending_publish ──► queued ──► processing ──► processed (terminal)
   │  (scheduled_at<=now)                                      │
   │                                                           ├─► retry_scheduled ──► pending_publish (loop)
   └─► cancelled (terminal)                                    └─► dead_letter (terminal)

retry_scheduled ─► cancelled (terminal)   // only before republish
```

- Immediate create → `pending_publish` (scheduled_at = now).
- Future create → `scheduled`.
- Publisher: `scheduled`(due) / `retry_scheduled`(due) → `pending_publish` → publish → `queued`.
- Worker: `queued` → `processing` → `processed` | `retry_scheduled` | `dead_letter`.
- `failed` removed (C3). Cancel only from `scheduled` / `retry_scheduled` (C6).

---

## 5. Database schema (accepted with minor notes)

`events` and `event_attempts` as in §8, adopted as-is with:
- Drop nothing; keep `locked_at`/`locked_by` for `FOR UPDATE SKIP LOCKED` claim
  recovery.
- `processed_events` table: **not created** (§8.3) — event row + status is the
  idempotency boundary.
- Partial unique index `UNIQUE(type, idempotency_key) WHERE idempotency_key IS NOT NULL`.
- Indexes on `(status, scheduled_at)` and `(status, next_attempt_at)` drive the
  publisher's due-queries.

---

## 6. Kafka topic plan (MVP)

```
events.main   # all work to be processed
events.dlq    # write-only audit sink for exhausted/permanent failures
```
Dropped for MVP: `events.retry` (C4), `events.processed` (deferred).
Single KRaft broker, no ZooKeeper.

---

## 7. Idempotency strategy (confirmed)

- **API:** check `(type, idempotency_key)`; rely on the partial unique index to
  resolve races; on conflict, reload and return the existing row.
- **Worker:** load row → if terminal (`processed`/`dead_letter`/`cancelled`),
  ack offset and skip → else atomic `queued -> processing` claim (only one
  winner) → record attempt → commit offset **after** the durable outcome
  (`processed` | `retry_scheduled` | `dead_letter`) is written.
- No exactly-once claim anywhere (§25).

---

## 8. Retry strategy (confirmed, PostgreSQL-backed)

- Classify `transient` vs `permanent` (§11). Permanent → straight to
  `dead_letter` (no retry).
- Transient → `retry_scheduled`, set `next_attempt_at` via backoff
  `5s, 30s, 2m`, max 3 (per-event `max_retries` overrides default).
- Publisher republishes due retries to `events.main`.
- On exhaustion → `dead_letter` + write to `events.dlq` + metric.

---

## 9. Scheduling / publisher strategy (confirmed)

- Poll every 2–5s. `SELECT ... FOR UPDATE SKIP LOCKED` a small batch.
- Mark `pending_publish`, publish, mark `queued` + `published_at`.
- Recover rows stuck in `pending_publish` past a stale timeout (crash between
  publish and status update → possible duplicate publish → tolerated by worker
  idempotency; this is the documented at-least-once gap, §24).

---

## 10. Dependency decisions (proposed — each justified)

| Concern     | Choice                     | Justification |
|-------------|----------------------------|---------------|
| HTTP        | **std `net/http`** (Go 1.22+ routing) | Method+path patterns removed the main reason for chi; zero dep; strong interview talking point. Add `chi` only if middleware needs grow. |
| Postgres    | **`jackc/pgx/v5`**         | De-facto standard; native, fast, good `pgxpool`. |
| SQL         | **handwritten**            | Matches §17; avoids codegen; explainable. Revisit `sqlc` later. |
| Kafka       | **`twmb/franz-go`**        | Modern, KRaft-friendly, no CGo, good consumer-group control. |
| Migrations  | **`pressly/goose`**        | Single tool, Go-native, embeddable; simple to run in compose. |
| Logging     | **std `log/slog`**         | Stdlib structured logging; no dep. |
| Metrics     | **`prometheus/client_golang`** | Required by scope. |
| UUID        | **`google/uuid`**          | Standard. |
| Test infra  | **`testcontainers-go`**    | Real Kafka + Postgres in Docker for integration/e2e (§18 line 962). |

Go version: target **1.24** (available locally). No DI framework, no ORM.

---

## 11. Refined milestone checklist

Assuming **design B** (single publisher). If design A is chosen, split M4 back
into "API publishes immediate" + "scheduler".

- **M0** — This review. *(awaiting approval)*
- **M1** — Scaffold: module, `cmd/{api,publisher,worker}`, config loader,
  slog, graceful shutdown, health endpoints, Makefile, docker-compose
  (postgres+kafka), `.env.example`, README. Gate: `go test/vet ./...`,
  `docker compose config`.
- **M2** — Migrations (goose) + domain types + status model + pgx repository +
  integration-test harness (testcontainers) + create/get/list. Gate: repo
  integration tests, idempotency constraint test.
- **M3** — API create/read/list + validation + Idempotency-Key + consistent
  errors + API metrics. Immediate events stored `pending_publish` (not yet
  published). Gate: API integration tests, duplicate-key returns same event.
- **M4** — Publisher: franz-go producer, envelope, drain due
  `scheduled`/`pending_publish`/`retry_scheduled`, `SKIP LOCKED`, stale-lock
  recovery, publish metrics. Gate: created event reaches `events.main`;
  `queued` only after publish; concurrency test (two publishers, no dup via
  claim). *(This is the merged M4+M7.)*
- **M5** — Worker: consumer, atomic claim, one simulated handler
  (`email.notification`), attempt recording, success, duplicate-delivery
  idempotency, worker metrics, graceful shutdown. Gate: e2e immediate event;
  duplicate delivery doesn't reprocess; restart-safe.
- **M6** — Retries + DLQ: classification, backoff, `retry_scheduled` +
  `next_attempt_at`, max retries, `events.dlq` publish, metrics. Gate: transient
  retries then succeeds; permanent → DLQ; exhaustion → DLQ.
- **M7** — Scheduling correctness hardening (future-not-early, cancel skip,
  concurrency) — largely covered by M4; this becomes a dedicated test milestone.
- **M8** — Observability: prometheus config, grafana dashboard, health/readiness,
  logs, runbook.
- **M9** — Reliability: limits/timeouts, `-race`, shutdown tests, smoke test,
  dead-code cleanup, README accuracy.
- **M10** — Portfolio: README, diagrams, trade-offs, failure modes, demo script,
  curl samples, grafana screenshots, interview talking points.

---

## 12. Risks & trade-offs (explicit)

- **Dual-write gap** (DB↔Kafka) — accepted, documented; upgrade path = outbox.
- **Duplicate publish** on publisher crash between publish and `queued` — tolerated
  by worker idempotency (at-least-once).
- **Polling latency** — up to `SCHEDULER_INTERVAL` delay on due events; acceptable
  for portfolio scale.
- **`events.dlq` write-only** — no automated reprocessing in MVP (manual via a
  future `POST /events/{id}/retry`).
- **Design B reorders milestones** — nothing flows end-to-end until the publisher
  exists (M4). Trade for a cleaner single-writer architecture.

---

## 13. Owner decisions still required

- **D1 (blocking):** Design **A** (API + scheduler both produce, plan's original
  ordering) or **B** (single publisher, recommended, merges M4+M7)?
- **D2:** Confirm module path `github.com/zhenisduissekov/go-event-platform` and that
  `zduissekov` is your GitHub username.
- **D3:** First handler = simulated `email.notification` (recommended)? Confirm.
- **D4:** Migration tool = `goose` (recommended) vs `golang-migrate`?
- **D5:** Include `kafka-ui` in compose for the demo? (recommended: yes)
- **D6:** Confirm defaults from §28 otherwise stand (backoff 5s/30s/2m, max
  retries 3, Idempotency-Key header, single KRaft broker, tracing post-MVP,
  no auth/frontend).

**No implementation will start until D1 (at minimum) is answered.**
