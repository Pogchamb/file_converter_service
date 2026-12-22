--changeset converter:001-create-inbox-events
CREATE TABLE inbox_events
(
    event_id      UUID PRIMARY KEY,
    payload       TEXT        NOT NULL,
    status        VARCHAR(32) NOT NULL,
    retry_count   INTEGER     NOT NULL DEFAULT 0,
    error_message TEXT,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL,
    CONSTRAINT chk_inbox_events_status CHECK (status IN ('NEW', 'PROCESSING', 'PROCESSED', 'FAILED'))
);

CREATE INDEX idx_inbox_events_status_created_at
    ON inbox_events (status, created_at);

CREATE INDEX idx_inbox_events_stuck_processing
    ON inbox_events (updated_at) WHERE status = 'PROCESSING';

--changeset converter:002-create-outbox-events
CREATE TABLE outbox_events
(
    id          UUID PRIMARY KEY,
    topic       VARCHAR(255) NOT NULL,
    message_key VARCHAR(255) NOT NULL,
    payload     TEXT         NOT NULL,
    status      VARCHAR(32)  NOT NULL,
    retry_count INTEGER      NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL,
    sent_at     TIMESTAMPTZ,
    CONSTRAINT chk_outbox_events_status CHECK (status IN ('NEW', 'SENT', 'FAILED'))
);

CREATE INDEX idx_outbox_events_status_created_at
    ON outbox_events (status, created_at);

