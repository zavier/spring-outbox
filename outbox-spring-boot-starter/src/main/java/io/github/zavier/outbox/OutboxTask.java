package io.github.zavier.outbox;

/**
 * A claimed outbox row. {@code payload} is the raw JSON text stored in the
 * {@code payload} column; handlers receive the parsed tree.
 */
public record OutboxTask(long id, String type, String payload, int attempts, int maxAttempts) {
}
