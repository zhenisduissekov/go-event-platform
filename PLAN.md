# Go Event Platform — Implementation Plan

## 1. Project Purpose

Build a focused backend portfolio project that demonstrates practical event-driven architecture in Go without unnecessary complexity.

The project should clearly showcase:

- Go backend engineering
- Kafka-based asynchronous processing
- Background workers
- Scheduled event dispatch
- At-least-once delivery semantics
- Idempotent consumers
- Retry handling
- Dead-letter processing
- PostgreSQL persistence
- Structured logging
- Prometheus metrics
- Clear operational behavior
- Automated testing
- Docker-based local development

The implementation must remain understandable enough to explain during interviews.

---

## 2. Product Definition

The system accepts generic events or jobs through an HTTP API and processes them asynchronously.

Example event types:

- `email.notification`
- `webhook.delivery`
- `report.generate`

The first implementation may simulate processing rather than integrate with real email providers or external services.

### Primary user flow

1. A client creates an event through `POST /events`.
2. The API validates the request.
3. The API stores the event in PostgreSQL.
4. Immediate events are queued for publication to Kafka.
5. Scheduled events remain pending until their scheduled time.
6. A scheduler identifies due events and queues them for publication.
7. A worker consumes events from Kafka.
8. The worker processes each event idempotently.
9. Successful events are marked as processed.
10. Failed events are retried according to policy.
11. Events exceeding retry limits are moved to a dead-letter topic and marked accordingly.
12. A client can retrieve event status and processing history through the API.

---

## 3. Scope

### MVP features

The MVP must include:

- Create an event
- Retrieve an event by ID
- List events with basic filtering
- Cancel a scheduled event
- Publish immediate events to Kafka
- Schedule future events
- Consume and process events
- Record processing attempts
- Prevent duplicate processing
- Retry transient failures
- Send exhausted events to a dead-letter topic
- Expose health endpoints
- Expose Prometheus metrics
- Produce structured logs
- Run locally using Docker Compose
- Include tests for core behavior

### Explicit non-goals

Do not add these during the MVP unless this plan is intentionally revised:

- Frontend
- User authentication
- Multi-tenancy
- Kubernetes
- Service mesh
- CQRS
- Event sourcing
- GraphQL
- Distributed tracing in the first milestone
- Complex workflow orchestration
- Custom Kafka protocol abstractions
- Exactly-once processing claims
- Multiple databases
- More than one Kafka implementation
- Cloud-specific deployment infrastructure
- Real email sending
- Real payment processing
- Complex RBAC
- Admin UI

---

## 4. Architectural Principles

1. PostgreSQL is the durable source of truth.
2. Kafka is the asynchronous delivery mechanism.
3. Delivery is at least once.
4. Consumers must be idempotent.
5. Processing status belongs in PostgreSQL.
6. Kafka offsets must only be committed after durable processing decisions.
7. Scheduling should use PostgreSQL, not delayed Kafka semantics.
8. Retry behavior must be explicit and observable.
9. The system should favor simple components over infrastructure sprawl.
10. Every major design decision must be explainable in an interview.
11. The project should be runnable locally with a small number of commands.
12. Avoid broad abstractions before at least two concrete implementations require them.

---

## 5. Proposed Repository Structure

```text
go-event-platform/
├── cmd/
│   ├── api/
│   │   └── main.go
│   ├── worker/
│   │   └── main.go
│   ├── scheduler/
│   │   └── main.go
│   └── dlq-worker/
│       └── main.go
├── internal/
│   ├── api/
│   │   ├── handler/
│   │   ├── middleware/
│   │   ├── request/
│   │   └── response/
│   ├── config/
│   ├── domain/
│   │   ├── event.go
│   │   ├── attempt.go
│   │   └── status.go
│   ├── service/
│   ├── repository/
│   │   └── postgres/
│   ├── messaging/
│   │   └── kafka/
│   ├── worker/
│   ├── scheduler/
│   ├── observability/
│   ├── clock/
│   └── testutil/
├── migrations/
├── tests/
│   ├── integration/
│   └── e2e/
├── deployments/
│   ├── prometheus/
│   └── grafana/
├── docker-compose.yml
├── Dockerfile
├── Makefile
├── go.mod
├── go.sum
├── .env.example
├── README.md
└── PLAN.md
```

Notes:

- Keep one Go module.
- Keep API, worker, scheduler, and optional DLQ worker as separate binaries.
- Shared internal packages are allowed.
- Do not create separate repositories.
- The DLQ worker may be omitted initially if dead-letter handling remains inside the main worker.

---

## 6. Runtime Components

### 6.1 API service

Responsibilities:

- Validate HTTP requests
- Create events
- Generate IDs
- Persist events
- Handle idempotency keys
- Expose event status
- List events
- Cancel scheduled events
- Expose health and metrics endpoints

Suggested endpoints:

```text
POST   /events
GET    /events/{id}
GET    /events
POST   /events/{id}/cancel
GET    /events/{id}/attempts
GET    /health/live
GET    /health/ready
GET    /metrics
```

Optional later:

```text
POST   /events/{id}/retry
```

### 6.2 Worker

Responsibilities:

- Consume Kafka records
- Validate event envelope
- Load current event state
- Enforce idempotency
- Mark event as processing
- Execute event handler
- Record each attempt
- Mark success
- Schedule retry on transient failure
- Send exhausted events to DLQ
- Emit logs and metrics

### 6.3 Scheduler

Responsibilities:

- Poll due scheduled events
- Claim events safely
- Publish claimed events to Kafka
- Mark them queued
- Avoid duplicate publication across scheduler instances
- Recover stale claims

Recommended MVP approach:

- Poll PostgreSQL every 2–5 seconds.
- Use `FOR UPDATE SKIP LOCKED`.
- Claim a small batch.
- Publish each event.
- Update status in the same controlled workflow.

### 6.4 Kafka

Initial topics:

```text
events.main
events.retry
events.dlq
```

Optional topic later:

```text
events.processed
```

Avoid creating many topics per event type during the MVP.

### 6.5 PostgreSQL

Responsibilities:

- Store event state
- Store payload
- Store idempotency information
- Store scheduling metadata
- Store attempt history
- Store retry metadata
- Support scheduler locking and querying
- Support status and operational inspection

---

## 7. Event State Model

Recommended statuses:

```text
scheduled
pending_publish
queued
processing
retry_scheduled
processed
failed
dead_letter
cancelled
```

### Allowed transitions

```text
scheduled
  -> pending_publish
  -> cancelled

pending_publish
  -> queued
  -> retry_scheduled
  -> failed

queued
  -> processing
  -> cancelled only if not yet consumed, if supported

processing
  -> processed
  -> retry_scheduled
  -> dead_letter

retry_scheduled
  -> pending_publish
  -> cancelled

failed
  -> retry_scheduled
  -> dead_letter

dead_letter
  -> optional manual retry later

processed
  -> terminal

cancelled
  -> terminal
```

For the first version, simplify if needed:

```text
scheduled -> queued -> processing -> processed
                           └-> retry_scheduled -> queued
                           └-> dead_letter
```

---

## 8. Data Model

### 8.1 `events`

Suggested fields:

```text
id                  UUID primary key
type                VARCHAR not null
payload             JSONB not null
status              VARCHAR not null
idempotency_key     VARCHAR null
scheduled_at        TIMESTAMPTZ null
next_attempt_at     TIMESTAMPTZ null
retry_count         INTEGER not null default 0
max_retries         INTEGER not null default 3
last_error          TEXT null
locked_at           TIMESTAMPTZ null
locked_by           VARCHAR null
published_at        TIMESTAMPTZ null
processing_started_at TIMESTAMPTZ null
processed_at        TIMESTAMPTZ null
cancelled_at        TIMESTAMPTZ null
created_at          TIMESTAMPTZ not null
updated_at          TIMESTAMPTZ not null
```

Recommended constraints:

```text
UNIQUE(type, idempotency_key) WHERE idempotency_key IS NOT NULL
```

Recommended indexes:

```text
INDEX(status)
INDEX(scheduled_at)
INDEX(next_attempt_at)
INDEX(status, scheduled_at)
INDEX(status, next_attempt_at)
INDEX(created_at)
```

### 8.2 `event_attempts`

Suggested fields:

```text
id              UUID primary key
event_id        UUID not null references events(id)
attempt_number  INTEGER not null
status          VARCHAR not null
error_type      VARCHAR null
error_message   TEXT null
started_at      TIMESTAMPTZ not null
finished_at     TIMESTAMPTZ null
worker_id       VARCHAR null
created_at      TIMESTAMPTZ not null
```

Recommended constraint:

```text
UNIQUE(event_id, attempt_number)
```

### 8.3 Optional `processed_events`

Avoid adding this table unless idempotency cannot be expressed cleanly through the `events` table and attempt records.

For the MVP, prefer using the event row and status transition as the idempotency boundary.

---

## 9. Event Envelope

Kafka message example:

```json
{
  "event_id": "8d7bb56e-f5cb-4f78-86ea-0e81bfb33fd7",
  "event_type": "email.notification",
  "payload": {
    "to": "user@example.com",
    "subject": "Welcome"
  },
  "attempt": 1,
  "occurred_at": "2026-07-19T14:00:00Z",
  "trace_id": "optional-correlation-id"
}
```

Rules:

- Kafka message contains the event ID.
- PostgreSQL remains authoritative.
- Worker should reload event state from PostgreSQL before processing.
- Do not trust stale payload or status blindly.
- Include schema version later only if event contracts evolve.

Optional field:

```json
{
  "version": 1
}
```

---

## 10. Idempotency Strategy

### API idempotency

Client may send:

```text
Idempotency-Key: external-request-123
```

Behavior:

1. API validates request.
2. API checks for an existing event with the same `(type, idempotency_key)`.
3. If found, return the existing event.
4. If not found, create it.
5. Database unique constraint resolves races.
6. If the unique constraint is hit, reload and return the existing row.

### Worker idempotency

Before processing:

1. Load event row.
2. If status is already `processed`, acknowledge Kafka record without processing again.
3. Attempt atomic status transition from eligible state to `processing`.
4. Only one worker should successfully claim processing.
5. Other duplicate deliveries should detect current/terminal state and exit safely.
6. Record attempt number transactionally.
7. Commit Kafka offset only after the database has a durable final decision.

Do not claim exactly-once execution for external side effects.

For simulated handlers, idempotency can be fully demonstrated through database state.

For real external calls later, use provider idempotency keys where available.

---

## 11. Retry Strategy

### Failure classification

Define at least two categories:

- transient
- permanent

Examples:

Transient:

- timeout
- temporary network failure
- HTTP 429
- HTTP 500–599
- temporary downstream unavailability

Permanent:

- invalid payload
- unsupported event type
- malformed destination
- HTTP 400-style validation failure

### Retry policy

Suggested MVP:

```text
maximum retries: 3
backoff:
  retry 1: 5 seconds
  retry 2: 30 seconds
  retry 3: 2 minutes
```

Implementation options:

#### Preferred MVP approach

Store retry timing in PostgreSQL:

- worker records failure
- sets status to `retry_scheduled`
- sets `next_attempt_at`
- scheduler republishes due retries to `events.main`

This keeps retry behavior observable and easy to query.

#### Alternative

Use a dedicated `events.retry` topic.

Use this only if implementation remains simple and delay semantics are clearly handled.

Avoid sleeping inside Kafka consumers for long periods.

### Dead-letter behavior

After maximum retries:

1. Mark event `dead_letter`.
2. Persist final attempt and error.
3. Publish event metadata to `events.dlq`.
4. Increment DLQ metric.
5. Do not continue retrying automatically.

Optional later:

```text
POST /events/{id}/retry
```

---

## 12. Scheduling Strategy

When an event is created:

- If `scheduled_at` is absent or due now, make it eligible for publication.
- If `scheduled_at` is in the future, save it as `scheduled`.

Scheduler loop:

1. Query due events:
   - `status = scheduled`
   - `scheduled_at <= now()`
2. Query due retries:
   - `status = retry_scheduled`
   - `next_attempt_at <= now()`
3. Claim with `FOR UPDATE SKIP LOCKED`.
4. Mark claimed rows `pending_publish`.
5. Publish to Kafka.
6. Mark `queued` and set `published_at`.
7. Recover rows stuck in `pending_publish` after a timeout.

Document the crash window between DB state update and Kafka publication.

For a stronger portfolio implementation, consider the transactional outbox pattern as a later milestone.

Do not start with the outbox unless explicitly approved.

---

## 13. Processing Handlers

Create a small handler interface:

```go
type Handler interface {
    Handle(ctx context.Context, event domain.Event) error
}
```

Suggested initial handlers:

### `email.notification`

Simulate work:

- validate `to`
- sleep for a short configurable duration
- log delivery
- optionally fail based on payload test flags

### `webhook.delivery`

Optional MVP-plus handler:

- perform HTTP POST to a configured test endpoint
- support timeout
- classify status codes
- pass event ID as idempotency header

### `report.generate`

Optional:

- simulate a longer-running job
- demonstrate worker timing metrics

Start with one handler. Add the second only after core infrastructure works.

---

## 14. API Contracts

### Create event

```http
POST /events
Content-Type: application/json
Idempotency-Key: optional-key
```

Request:

```json
{
  "type": "email.notification",
  "payload": {
    "to": "user@example.com",
    "subject": "Welcome"
  },
  "scheduled_at": "2026-07-20T16:00:00Z",
  "max_retries": 3
}
```

Response:

```json
{
  "id": "8d7bb56e-f5cb-4f78-86ea-0e81bfb33fd7",
  "type": "email.notification",
  "status": "scheduled",
  "scheduled_at": "2026-07-20T16:00:00Z",
  "retry_count": 0,
  "max_retries": 3,
  "created_at": "2026-07-19T14:00:00Z"
}
```

### Retrieve event

```http
GET /events/{id}
```

Include:

- event metadata
- current status
- retry count
- last error
- timestamps

### List events

```http
GET /events?status=dead_letter&type=email.notification&limit=50&offset=0
```

Keep filtering limited to:

- status
- type
- created time range
- pagination

### Cancel event

```http
POST /events/{id}/cancel
```

Only allow cancellation for:

- scheduled
- retry_scheduled
- pending publication states if safe

Return conflict for terminal or currently processing events.

---

## 15. Observability

### Structured logging

Use structured JSON logs.

Every relevant log should include when available:

```text
service
event_id
event_type
status
attempt
worker_id
kafka_topic
kafka_partition
kafka_offset
duration_ms
error
```

Avoid logging full sensitive payloads by default.

### Prometheus metrics

API:

```text
http_requests_total
http_request_duration_seconds
events_created_total
events_creation_failed_total
```

Worker:

```text
events_processed_total
events_processing_failed_total
events_retried_total
events_dead_letter_total
event_processing_duration_seconds
worker_inflight_events
```

Scheduler:

```text
scheduler_scans_total
scheduler_due_events_total
scheduler_published_total
scheduler_publish_failed_total
scheduler_scan_duration_seconds
```

Kafka:

```text
kafka_publish_total
kafka_publish_failed_total
kafka_consume_total
```

Optional later:

```text
consumer lag
```

### Health checks

API:

```text
/health/live
/health/ready
```

Worker and scheduler may expose separate HTTP health ports.

Readiness should check required dependencies:

- PostgreSQL
- Kafka, where appropriate

Liveness should avoid expensive dependency checks.

### Grafana

Provide one simple dashboard with:

- created events
- processed events
- failed events
- retry count
- DLQ count
- processing latency
- scheduler activity

---

## 16. Configuration

Configuration should come from environment variables.

Suggested variables:

```text
APP_ENV
LOG_LEVEL

HTTP_ADDR

POSTGRES_DSN

KAFKA_BROKERS
KAFKA_TOPIC_MAIN
KAFKA_TOPIC_DLQ
KAFKA_CONSUMER_GROUP

SCHEDULER_INTERVAL
SCHEDULER_BATCH_SIZE
SCHEDULER_STALE_LOCK_TIMEOUT

WORKER_CONCURRENCY
WORKER_ID
PROCESSING_TIMEOUT

DEFAULT_MAX_RETRIES

METRICS_ADDR
```

Requirements:

- Provide `.env.example`.
- Validate required values at startup.
- Fail fast on invalid configuration.
- Do not silently use unsafe production defaults.
- Allow sensible local development defaults only where clear.

---

## 17. Dependencies

Prefer a minimal dependency set.

Likely categories:

- HTTP router
- PostgreSQL driver/query tool
- Kafka client
- SQL migrations
- structured logger
- Prometheus client
- UUID library
- test assertion helpers if needed

Claude must justify each dependency before adding it.

Avoid:

- full dependency injection frameworks
- large application frameworks
- complex ORM unless intentionally selected
- unnecessary code generation
- multiple Kafka libraries

Potential choices to evaluate:

```text
HTTP: chi or standard net/http
Postgres: pgx
Queries: handwritten SQL or sqlc
Kafka: franz-go
Logging: slog
Metrics: prometheus/client_golang
Migrations: golang-migrate or goose
```

Recommended default:

- standard library `net/http` or `chi`
- `pgx`
- handwritten SQL initially
- `franz-go`
- standard library `slog`
- Prometheus client
- one migration tool

---

## 18. Testing Strategy

### Unit tests

Cover:

- status transitions
- retry decision logic
- backoff calculation
- handler error classification
- API validation
- idempotency decisions
- cancellation rules

### Repository integration tests

Run against PostgreSQL.

Cover:

- create event
- duplicate idempotency key
- claim scheduled events
- concurrent scheduler claims
- atomic processing claim
- attempt insertion
- retry scheduling
- terminal status handling

### Kafka integration tests

Cover:

- publish message
- consume message
- duplicate delivery behavior
- failure and retry path
- DLQ publication

Use real Kafka in Docker for integration tests rather than excessive mocks.

### End-to-end tests

Minimum scenarios:

1. Immediate event succeeds.
2. Scheduled event processes after due time.
3. Duplicate API request returns same event.
4. Duplicate Kafka delivery does not process twice.
5. Transient failure retries and later succeeds.
6. Permanent failure goes directly to dead letter.
7. Retry exhaustion moves event to dead letter.
8. Cancelled scheduled event is not published.
9. Worker restart does not corrupt event state.
10. Two scheduler instances do not publish the same event simultaneously.

### Test philosophy

- Prefer deterministic tests.
- Inject a clock where scheduling/backoff is tested.
- Avoid fixed sleeps in unit tests.
- Keep external side effects simulated.
- Make integration tests easy to run locally.
- Do not claim race safety without concurrency tests.

---

## 19. Security and Reliability Baseline

MVP baseline:

- Validate event type.
- Validate payload size.
- Set HTTP request body limits.
- Set HTTP server timeouts.
- Set Kafka processing timeouts.
- Avoid logging secrets or full payloads.
- Use parameterized SQL.
- Gracefully handle shutdown.
- Stop accepting new work during shutdown.
- Finish or safely abandon in-flight work.
- Close Kafka and DB clients.
- Return consistent API errors.
- Include request IDs.

Not required initially:

- authentication
- TLS termination inside the app
- encryption key management
- tenant isolation

---

## 20. Docker Compose Environment

Required services:

```text
postgres
kafka
api
worker
scheduler
prometheus
grafana
```

Optional:

```text
kafka-ui
```

The local stack should support:

```bash
docker compose up --build
```

or:

```bash
make up
```

Requirements:

- health checks
- named Postgres volume
- clear port mappings
- no hardcoded secrets beyond local development
- repeatable migrations
- documented topic initialization if needed

Avoid ZooKeeper if the selected Kafka image supports KRaft cleanly.

---

## 21. Makefile Targets

Suggested targets:

```text
make help
make deps
make fmt
make lint
make vet
make test
make test-unit
make test-integration
make build
make run-api
make run-worker
make run-scheduler
make up
make down
make logs
make migrate-up
make migrate-down
make seed
make smoke
```

Only add targets that are actually implemented.

---

## 22. Implementation Milestones

Claude must work milestone by milestone and stop for review after each milestone.

### Milestone 0 — Validate design

Deliverables:

- Review this plan
- Identify contradictions
- Propose only necessary changes
- Produce architecture diagram
- Produce dependency decision record
- Produce implementation checklist
- Do not write product code

Acceptance criteria:

- Scope remains focused
- Retry strategy is explicit
- Idempotency strategy is explicit
- State transitions are agreed
- Kafka topics are agreed
- Database model is agreed

### Milestone 1 — Repository scaffold

Deliverables:

- Initialize Go module
- Create `cmd/api`, `cmd/worker`, `cmd/scheduler`
- Add config loader
- Add structured logging
- Add graceful shutdown foundations
- Add health endpoints
- Add Makefile
- Add Docker Compose with PostgreSQL and Kafka
- Add `.env.example`
- Add initial README

Acceptance criteria:

```bash
go test ./...
go vet ./...
docker compose config
```

All pass.

No event-processing implementation yet.

### Milestone 2 — Database and migrations

Deliverables:

- Add migrations
- Add event domain types
- Add event status model
- Add PostgreSQL repository
- Add integration test setup
- Implement create/get/list event repository methods
- Add retry/attempt persistence foundations

Acceptance criteria:

- migrations run cleanly
- repository integration tests pass
- idempotency unique constraint is tested
- event status values are validated

### Milestone 3 — API create/read flow

Deliverables:

- `POST /events`
- `GET /events/{id}`
- `GET /events`
- request validation
- idempotency header support
- consistent errors
- API metrics

Immediate events may be stored as `pending_publish` but not yet published if Kafka is deferred to next milestone.

Acceptance criteria:

- API integration tests pass
- duplicate idempotency request returns same event
- malformed requests return stable errors

### Milestone 4 — Kafka publication

Deliverables:

- Kafka producer
- event envelope
- immediate event publication
- publish metrics
- durable status update
- failure handling
- local Kafka configuration

Acceptance criteria:

- created immediate event reaches Kafka
- event becomes queued only after successful publication
- publish failure remains recoverable
- integration tests pass

Document the DB/Kafka consistency gap.

### Milestone 5 — Worker processing

Deliverables:

- Kafka consumer
- event claim logic
- one simulated handler
- attempt recording
- success status
- duplicate-delivery idempotency
- worker metrics
- graceful shutdown

Acceptance criteria:

- immediate event processes end to end
- duplicate Kafka delivery does not process terminal event twice
- attempt history is stored
- worker restart behavior is tested

### Milestone 6 — Retries and DLQ

Deliverables:

- failure classification
- backoff calculation
- retry scheduling in PostgreSQL
- maximum retries
- dead-letter topic publication
- dead-letter status
- retry/DLQ metrics

Acceptance criteria:

- transient failure retries
- later success works
- permanent failure does not retry unnecessarily
- exhausted event reaches DLQ
- all attempts are visible

### Milestone 7 — Scheduler

Deliverables:

- due event query
- due retry query
- safe batch claiming
- Kafka publication
- stale claim recovery
- scheduler metrics
- concurrency tests

Acceptance criteria:

- future event is not processed early
- due event is processed
- two scheduler instances do not publish the same row through normal claim flow
- cancelled scheduled event is skipped

### Milestone 8 — Observability stack

Deliverables:

- Prometheus configuration
- Grafana dashboard
- service health checks
- useful structured logs
- runbook section in README

Acceptance criteria:

- metrics scrape successfully
- dashboard displays processing activity
- retries and DLQ are visible
- readiness behaves correctly when dependencies are unavailable

### Milestone 9 — Reliability hardening

Deliverables:

- request limits and timeouts
- processing timeout
- shutdown behavior tests
- stale processing recovery decision
- load/smoke test
- cleanup of dead code
- documentation review

Acceptance criteria:

- no known data races under `go test -race ./...`
- clean shutdown is demonstrated
- app survives dependency restart scenarios reasonably
- README matches actual commands

### Milestone 10 — Portfolio presentation

Deliverables:

- polished README
- architecture diagram
- sequence diagrams
- trade-off section
- failure-mode section
- demo script
- sample curl commands
- screenshots of Grafana
- interview talking points
- clear future improvements

Acceptance criteria:

- reviewer can run the project
- reviewer can understand the architecture in under 10 minutes
- core design decisions are documented
- no unsupported claims such as exactly-once delivery

---

## 23. Architecture Decisions to Document

Create short ADRs or a design-decisions section covering:

1. Why PostgreSQL is the source of truth.
2. Why Kafka provides at-least-once delivery.
3. Why idempotency is required.
4. Why retries are scheduled through PostgreSQL.
5. Why the scheduler uses `SKIP LOCKED`.
6. Why the project uses one repository and one Go module.
7. Why a transactional outbox is deferred.
8. Why authentication and frontend are excluded.
9. Why only one event handler is implemented first.
10. Why exactly-once is not claimed.

---

## 24. Known Trade-Offs

The first version may have a dual-write consistency gap:

```text
database update -> Kafka publish
```

or:

```text
Kafka publish -> database update
```

This must be documented honestly.

Potential later improvement:

- transactional outbox
- outbox publisher
- deduplicated publication
- replay tooling

Do not introduce the outbox automatically. Claude must first demonstrate that the simpler design is implemented and understood.

Other accepted MVP trade-offs:

- polling scheduler
- SQLite is not used; PostgreSQL is required
- simulated event handler
- no authentication
- limited API filtering
- no event schema registry
- one Kafka consumer group
- no multi-region behavior

---

## 25. Definition of Done for MVP

The MVP is complete when all of these are true:

- [ ] A client can create an immediate event.
- [ ] A client can create a scheduled event.
- [ ] Events are persisted in PostgreSQL.
- [ ] Immediate events are published to Kafka.
- [ ] Scheduled events are published when due.
- [ ] Worker processes an event.
- [ ] Duplicate delivery does not create duplicate processing state.
- [ ] Processing attempts are recorded.
- [ ] Transient failures retry with backoff.
- [ ] Permanent failures do not retry indefinitely.
- [ ] Exhausted failures move to DLQ.
- [ ] Event status is available through API.
- [ ] Logs are structured.
- [ ] Prometheus metrics are exposed.
- [ ] Grafana dashboard shows core behavior.
- [ ] Docker Compose starts the stack.
- [ ] Core unit, integration, and end-to-end tests pass.
- [ ] README explains setup and trade-offs.
- [ ] No exactly-once claim appears in documentation.
- [ ] The implementation can be explained clearly in an interview.

---

## 26. Instructions for Claude and Its Agents

Claude should treat this file as the controlling project plan.

### Required behavior

1. Read the complete plan before making changes.
2. Inspect the repository before proposing implementation.
3. Produce a more detailed milestone plan before coding.
4. Flag contradictions or unnecessary complexity.
5. Do not silently change scope.
6. Work one milestone at a time.
7. Stop after each milestone and report.
8. List files created, modified, and removed.
9. Explain each external dependency added.
10. Run required validation commands.
11. Report failures honestly.
12. Do not mark a milestone complete while acceptance criteria fail.
13. Prefer small, reviewable commits.
14. Do not perform broad refactors outside the current milestone.
15. Preserve the explainability of the architecture.
16. Update README and this plan when intentional decisions change.
17. Ask for approval before introducing:
    - transactional outbox
    - another database
    - another broker
    - Kubernetes
    - authentication
    - a frontend
    - event sourcing
    - CQRS
    - new runtime services

### Required milestone report format

```text
## Milestone
- Name:
- Status: COMPLETE / PARTIAL / BLOCKED

## Work completed
- ...

## Files changed
- path: reason

## Commands run
- command
- result

## Tests
- passed:
- failed:

## Decisions made
- ...

## Risks or unresolved questions
- ...

## Acceptance criteria
- [x] ...
- [ ] ...

## Recommended next step
- ...
```

---

## 27. Open Questions for Owner Review

These questions should be answered before implementation proceeds too far.

### Product domain

1. Should the project remain a generic event/job platform, or should it use a concrete domain such as notifications?
2. Which first handler should be implemented?
   - simulated email notification
   - webhook delivery
   - report generation
3. Should payloads remain generic JSON, or should each event type have a validated schema?

### API

4. Should API idempotency use an HTTP `Idempotency-Key` header?
5. Should the create endpoint return immediately after DB persistence, or only after Kafka publication succeeds?
6. Is cancellation required in the first public MVP?
7. Is manual retry from DLQ required before the portfolio release?

### Retry and scheduling

8. Is PostgreSQL-backed retry scheduling acceptable?
9. What should the default maximum retry count be?
10. What backoff schedule should be used?
11. Should scheduled events support updates before execution?

### Architecture

12. Should the first version implement the transactional outbox, or explicitly defer it?
13. Should API, worker, and scheduler run as separate Docker containers?
14. Should Kafka use a single broker locally?
15. Should a Kafka UI be included for demonstration?

### Data

16. Should full payloads be stored indefinitely?
17. Should event attempts store full errors or sanitized summaries?
18. Is event deletion required, or should events remain as an audit history?

### Observability

19. Should OpenTelemetry tracing be part of the MVP or a post-MVP extension?
20. Which Grafana panels would be most valuable for the portfolio demo?

### Portfolio presentation

21. Who is the primary reviewer?
   - backend hiring manager
   - infrastructure/platform engineer
   - senior Go engineer
22. Should the project optimize more for clean code or infrastructure depth?
23. Should a short technical article accompany the repository?
24. Should the demo include intentionally failing events to show retries and DLQ?
25. How much time should the first working release take?

---

## 28. Suggested Initial Owner Decisions

These defaults are recommended unless deliberately changed:

```text
Domain:
  Generic event platform with one simulated email.notification handler

API idempotency:
  HTTP Idempotency-Key header

Source of truth:
  PostgreSQL

Messaging:
  Kafka with at-least-once delivery

Retries:
  PostgreSQL-backed retry scheduling

Backoff:
  5 seconds, 30 seconds, 2 minutes

Maximum retries:
  3

Scheduling:
  PostgreSQL polling with FOR UPDATE SKIP LOCKED

Outbox:
  Deferred until core MVP works

Containers:
  API, worker, scheduler as separate containers

Kafka:
  One local KRaft broker

Kafka UI:
  Optional but recommended for demo

Tracing:
  Post-MVP

Authentication:
  Excluded

Frontend:
  Excluded

First release target:
  Core API + Kafka + worker + Postgres before retries/scheduler

Portfolio demo:
  Include success, transient failure, retry, and DLQ scenarios
```

---

## 29. First Claude Task

Claude should receive this instruction after opening the repository:

```text
Read PLAN.md completely.

Do not write implementation code yet.

Perform Milestone 0 only:

1. Review the plan for contradictions, unnecessary complexity, and missing decisions.
2. Inspect the current repository state.
3. Propose a refined architecture that remains within scope.
4. Produce:
   - final component list
   - event state machine
   - database schema proposal
   - Kafka topic plan
   - idempotency strategy
   - retry strategy
   - scheduling strategy
   - dependency choices
   - milestone checklist
   - explicit risks and trade-offs
5. Identify any owner decisions still required.
6. Do not create product code.
7. Stop and wait for approval.
```
