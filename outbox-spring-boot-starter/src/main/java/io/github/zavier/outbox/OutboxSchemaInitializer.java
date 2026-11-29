package io.github.zavier.outbox;

import jakarta.annotation.PostConstruct;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Creates the table and indexes for demos and tests. In production, put the
 * same DDL in your migration tool instead of enabling this.
 */
public class OutboxSchemaInitializer {

    private final JdbcTemplate jdbc;
    private final String table;

    public OutboxSchemaInitializer(JdbcTemplate jdbc, String table) {
        this.jdbc = jdbc;
        this.table = table;
    }

    @PostConstruct
    public void initialize() {
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS %s (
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
                    CONSTRAINT %s_dedupe UNIQUE (dedupe_key),
                    CONSTRAINT %s_entity_pair CHECK ((entity_type IS NULL) = (entity_id IS NULL))
                )
                """.formatted(table, table, table));

        jdbc.execute("CREATE INDEX IF NOT EXISTS %s_claim_idx ON %s (next_at, id) WHERE status = 'PENDING'"
                .formatted(table, table));
        jdbc.execute("CREATE INDEX IF NOT EXISTS %s_entity_idx ON %s (entity_type, entity_id, id) WHERE status = 'PENDING'"
                .formatted(table, table));
    }
}
