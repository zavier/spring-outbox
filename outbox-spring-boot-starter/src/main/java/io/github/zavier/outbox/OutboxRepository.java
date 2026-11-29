package io.github.zavier.outbox;

import java.util.List;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * All SQL lives here. The table name is validated once, then interpolated into
 * the statements; every value is still passed as a bind parameter.
 */
public class OutboxRepository {

    private static final String CLAIM_SQL = """
            WITH claimed AS (
                SELECT o.id FROM %s o
                WHERE o.status = 'PENDING'
                  AND o.attempts < o.max_attempts
                  AND o.next_at <= now()
                  AND (o.locked_until IS NULL OR o.locked_until < now())
                  AND (o.entity_type IS NULL OR NOT EXISTS (
                      SELECT 1 FROM %s p
                      WHERE p.entity_type = o.entity_type
                        AND p.entity_id = o.entity_id
                        AND p.id < o.id
                        AND p.status = 'PENDING'
                  ))
                  %s
                ORDER BY o.next_at, o.id
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            UPDATE %s o
            SET locked_until = now() + (? * interval '1 second'),
                attempts = attempts + 1
            FROM claimed c
            WHERE o.id = c.id
            RETURNING o.id, o.type, o.payload::text AS payload, o.attempts, o.max_attempts
            """;

    private final JdbcTemplate jdbc;
    private final String table;
    private final int defaultMaxAttempts;

    public OutboxRepository(JdbcTemplate jdbc, String table) {
        this(jdbc, table, 5);
    }

    public OutboxRepository(JdbcTemplate jdbc, String table, int defaultMaxAttempts) {
        if (table == null || !table.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException("Illegal outbox table name: " + table);
        }
        if (defaultMaxAttempts < 1) {
            throw new IllegalArgumentException("defaultMaxAttempts must be >= 1");
        }
        this.jdbc = jdbc;
        this.table = table;
        this.defaultMaxAttempts = defaultMaxAttempts;
    }

    /**
     * Inserts a task. Must be called inside the business transaction; the
     * {@link JdbcTemplate} joins it automatically.
     *
     * @return the new id, or {@code -1} when {@code dedupeKey} already exists
     */
    public long insert(String type, String dedupeKey, String payloadJson, String entityType, String entityId) {
        String sql = """
                INSERT INTO %s (type, dedupe_key, payload, entity_type, entity_id, max_attempts)
                VALUES (?, ?, ?::jsonb, ?, ?, ?)
                ON CONFLICT (dedupe_key) DO NOTHING
                RETURNING id
                """.formatted(table);
        Long id = jdbc.query(sql, rs -> rs.next() ? rs.getLong(1) : null,
                type, dedupeKey, payloadJson, entityType, entityId, defaultMaxAttempts);
        return id == null ? -1L : id;
    }

    /**
     * Claims up to {@code limit} rows, sets a lease and increments attempts in
     * one statement. Rows with an entity key are claimed only when no earlier
     * pending row of the same entity exists, which serialises that entity.
     */
    public List<OutboxTask> claim(int limit, long leaseSeconds, boolean requireEntity) {
        String extra = requireEntity ? "AND o.entity_type IS NOT NULL" : "";
        String sql = CLAIM_SQL.formatted(table, table, extra, table);
        return jdbc.query(sql,
                (rs, rowNum) -> new OutboxTask(
                        rs.getLong("id"),
                        rs.getString("type"),
                        rs.getString("payload"),
                        rs.getInt("attempts"),
                        rs.getInt("max_attempts")),
                limit, leaseSeconds);
    }

    public int delete(long id) {
        return jdbc.update("DELETE FROM " + table + " WHERE id = ?", id);
    }

    public int backoff(long id, long delaySeconds, String error) {
        String sql = "UPDATE " + table
                + " SET locked_until = NULL, next_at = now() + (? * interval '1 second'), last_error = ?"
                + " WHERE id = ?";
        return jdbc.update(sql, delaySeconds, truncate(error), id);
    }

    public int markDead(long id, String error) {
        String sql = "UPDATE " + table
                + " SET status = 'DEAD', locked_until = NULL, last_error = ? WHERE id = ?";
        return jdbc.update(sql, truncate(error), id);
    }

    /** Moves a DEAD task back to PENDING so it can be retried manually. */
    public int requeueDead(long id) {
        String sql = "UPDATE " + table
                + " SET status = 'PENDING', attempts = 0, next_at = now(), locked_until = NULL, last_error = NULL"
                + " WHERE id = ? AND status = 'DEAD'";
        return jdbc.update(sql, id);
    }

    /**
     * Marks rows DEAD when the process died after their last attempt. Without
     * this they would stay PENDING forever, because the claim excludes rows
     * whose attempts reached max_attempts.
     */
    public int sweepExhausted() {
        String sql = """
                UPDATE %s
                SET status = 'DEAD', locked_until = NULL
                WHERE status = 'PENDING'
                  AND attempts >= max_attempts
                  AND (locked_until IS NULL OR locked_until < now())
                """.formatted(table);
        return jdbc.update(sql);
    }

    public long countByStatus(String status) {
        Long count = jdbc.queryForObject(
                "SELECT count(*) FROM " + table + " WHERE status = ?", Long.class, status);
        return count == null ? 0L : count;
    }

    /** Age of the oldest PENDING row in seconds; useful for alerting. */
    public long oldestPendingAgeSeconds() {
        Long seconds = jdbc.queryForObject("""
                SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::bigint
                FROM %s WHERE status = 'PENDING'
                """.formatted(table), Long.class);
        return seconds == null ? 0L : seconds;
    }

    private static String truncate(String error) {
        if (error == null) {
            return null;
        }
        return error.length() <= 2000 ? error : error.substring(0, 2000);
    }
}
