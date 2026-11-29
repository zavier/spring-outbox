package io.github.zavier.outbox;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Maps {@code type} to the bean that can handle it. Duplicate types fail fast
 * at startup instead of silently picking one.
 */
public class OutboxHandlerRegistry {

    private final Map<String, OutboxHandler> handlers = new HashMap<>();

    public OutboxHandlerRegistry(Collection<OutboxHandler> handlers) {
        for (OutboxHandler handler : handlers) {
            OutboxHandler previous = this.handlers.put(handler.type(), handler);
            if (previous != null) {
                throw new IllegalStateException("Duplicate OutboxHandler for type '" + handler.type()
                        + "': " + previous.getClass().getName() + " and " + handler.getClass().getName());
            }
        }
    }

    public Optional<OutboxHandler> find(String type) {
        return Optional.ofNullable(handlers.get(type));
    }

    public Set<String> types() {
        return Set.copyOf(handlers.keySet());
    }
}
