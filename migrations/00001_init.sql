-- +goose Up
-- +goose StatementBegin
CREATE TABLE events (
    id                    UUID PRIMARY KEY,
    type                  VARCHAR NOT NULL,
    payload               JSONB NOT NULL,
    status                VARCHAR NOT NULL,
    idempotency_key       VARCHAR,
    scheduled_at          TIMESTAMPTZ,
    next_attempt_at       TIMESTAMPTZ,
    retry_count           INTEGER NOT NULL DEFAULT 0,
    max_retries           INTEGER NOT NULL DEFAULT 3,
    last_error            TEXT,
    locked_at             TIMESTAMPTZ,
    locked_by             VARCHAR,
    published_at          TIMESTAMPTZ,
    processing_started_at TIMESTAMPTZ,
    processed_at          TIMESTAMPTZ,
    cancelled_at          TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL
);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE UNIQUE INDEX events_type_idempotency_key_uniq
    ON events (type, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE INDEX events_status_idx ON events (status);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE INDEX events_status_scheduled_at_idx ON events (status, scheduled_at);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE INDEX events_status_next_attempt_at_idx ON events (status, next_attempt_at);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE INDEX events_created_at_idx ON events (created_at);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TABLE event_attempts (
    id             UUID PRIMARY KEY,
    event_id       UUID NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL,
    status         VARCHAR NOT NULL,
    error_type     VARCHAR,
    error_message  TEXT,
    started_at     TIMESTAMPTZ NOT NULL,
    finished_at    TIMESTAMPTZ,
    worker_id      VARCHAR,
    created_at     TIMESTAMPTZ NOT NULL,
    UNIQUE (event_id, attempt_number)
);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE INDEX event_attempts_event_id_idx ON event_attempts (event_id);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS event_attempts;
-- +goose StatementEnd
-- +goose StatementBegin
DROP TABLE IF EXISTS events;
-- +goose StatementEnd
