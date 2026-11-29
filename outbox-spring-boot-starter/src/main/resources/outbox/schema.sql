-- Reference schema for the default table name ("outbox").
-- In production, copy this into your migration tool instead of enabling
-- outbox.initialize-schema.

CREATE TABLE IF NOT EXISTS outbox (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type         text        NOT NULL,
    dedupe_key   text        NOT NULL,
    payload      jsonb       NOT NULL,
    status       text        NOT NULL DEFAULT 'PENDING'
                             CHECK (status IN ('PENDING', 'DEAD')),
    attempts     int         NOT NULL DEFAULT 0,
    max_attempts int         NOT NULL DEFAULT 5,
    next_at      timestamptz NOT NULL DEFAULT now(),
    locked_until timestamptz,
    last_error   text,
    entity_type  text,
    entity_id    text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT outbox_dedupe UNIQUE (dedupe_key),
    CONSTRAINT outbox_entity_pair CHECK ((entity_type IS NULL) = (entity_id IS NULL))
);

CREATE INDEX IF NOT EXISTS outbox_claim_idx
    ON outbox (next_at, id)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS outbox_entity_idx
    ON outbox (entity_type, entity_id, id)
    WHERE status = 'PENDING';
