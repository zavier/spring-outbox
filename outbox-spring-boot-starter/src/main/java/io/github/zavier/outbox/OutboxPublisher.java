package io.github.zavier.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Enqueues tasks. Call it inside the business transaction: the insert joins it,
 * so the task and the business row are committed or rolled back together.
 */
public class OutboxPublisher {

    private final OutboxRepository repository;
    private final ObjectMapper objectMapper;

    public OutboxPublisher(OutboxRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    /** Unordered task: it can run in parallel with anything else. */
    public long enqueue(String type, String dedupeKey, Object payload) {
        return enqueue(type, dedupeKey, payload, null, null);
    }

    /**
     * Entity-keyed task: rows of the same {@code entityType + entityId} run in
     * insertion order. Pass {@code null} for both to opt out of ordering.
     *
     * @return the new task id, or {@code -1} if {@code dedupeKey} was seen before
     */
    public long enqueue(String type, String dedupeKey, Object payload, String entityType, String entityId) {
        if ((entityType == null) != (entityId == null)) {
            throw new IllegalArgumentException("entityType and entityId must be both null or both set");
        }
        String json = objectMapper.valueToTree(payload).toString();
        return repository.insert(type, dedupeKey, json, entityType, entityId);
    }
}
