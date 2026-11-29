package io.github.zavier.outbox;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Handles one task type. Register an implementation as a Spring bean; the
 * registry picks it up automatically.
 */
public interface OutboxHandler {

    /** Must match the {@code type} used when enqueuing. */
    String type();

    /**
     * Executes the task. Throwing {@link PermanentFailureException} moves the
     * task straight to {@code DEAD}; any other exception triggers a retry with
     * exponential backoff.
     */
    void handle(JsonNode payload) throws Exception;
}
