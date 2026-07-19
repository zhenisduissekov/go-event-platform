# Architecture Decision Records

Short ADRs covering the decisions PLAN.md §23 asks to document. Each is framed as
Context → Decision → Consequences.

## ADR-1 — PostgreSQL is the source of truth
**Context:** We need durable, queryable state with strong consistency for status
transitions and idempotency.
**Decision:** All authoritative state (status, payload, attempts, scheduling,
locks) lives in PostgreSQL. Kafka carries only the event ID; the worker reloads
state from Postgres before acting.
**Consequences:** Simple mental model and easy operational inspection. Kafka
outages don't lose state. Cost: a dual-write gap between DB and Kafka (ADR-7).

## ADR-2 — Kafka provides at-least-once delivery
**Context:** Asynchronous processing with decoupled producers/consumers.
**Decision:** Use Kafka with manual offset commits *after* a durable processing
decision. No exactly-once claim.
**Consequences:** Duplicates are possible and must be handled by idempotent
consumers (ADR-3). Offsets never advance past unprocessed work.

## ADR-3 — Idempotent consumers via atomic status claim
**Context:** At-least-once means the same event can be delivered more than once.
**Decision:** The worker performs an atomic `queued → processing` UPDATE; only
one delivery wins. Terminal events are skipped. API idempotency uses a partial
unique index on `(type, idempotency_key)`.
**Consequences:** Duplicate deliveries and duplicate API requests are safe. No
separate dedup table needed.

## ADR-4 — Retries are scheduled through PostgreSQL
**Context:** Transient failures need bounded, observable retries.
**Decision:** On transient failure the worker sets `retry_scheduled` +
`next_attempt_at` (backoff 5s/30s/2m). The publisher republishes due retries.
No `events.retry` topic, no sleeping in consumers.
**Consequences:** Retry state is fully queryable in SQL. Retry latency is bounded
by the publisher poll interval.

## ADR-5 — The scheduler/publisher uses `FOR UPDATE SKIP LOCKED`
**Context:** Multiple publisher instances must not publish the same row twice.
**Decision:** Claim due rows with `SELECT … FOR UPDATE SKIP LOCKED` inside the
UPDATE that marks them `pending_publish`.
**Consequences:** Safe horizontal scaling of the publisher; stale `pending_publish`
locks are recovered after a timeout.

## ADR-6 — One repository, one Go module, separate binaries
**Context:** API, publisher, and worker are separate runtime concerns.
**Decision:** A single Go module with `cmd/api`, `cmd/publisher`, `cmd/worker`
sharing `internal/` packages.
**Consequences:** Shared types with zero cross-repo overhead; each service ships
as its own container.

## ADR-7 — Transactional outbox is deferred
**Context:** The DB→Kafka dual write can drop or duplicate a publish on crash.
**Decision:** Keep the simpler design for the MVP and make the **publisher the
sole Kafka writer** so the gap lives in one place. Document it honestly.
**Consequences:** Rare duplicate publishes on crash, tolerated by ADR-3. Clear
upgrade path: write to an outbox table in the same transaction, publish from it.

## ADR-8 — Authentication and frontend are excluded
**Context:** This is a backend architecture portfolio piece.
**Decision:** No auth, no UI. Focus on event-driven correctness and operability.
**Consequences:** Smaller scope; add an auth middleware and a UI later if needed.

## ADR-9 — One event handler first (`email.notification`)
**Context:** Avoid broad abstractions before two concrete implementations exist.
**Decision:** Ship one simulated handler behind a small `Handler` interface +
registry; add more later.
**Consequences:** The processing pipeline is proven end-to-end with minimal
surface. The handler carries test hooks to exercise retry/DLQ paths.

## ADR-10 — Exactly-once is not claimed
**Context:** Exactly-once for external side effects is not achievable here.
**Decision:** Guarantee at-least-once + idempotency; state so explicitly in docs
and code.
**Consequences:** Honest guarantees. For real external calls, use provider
idempotency keys.
