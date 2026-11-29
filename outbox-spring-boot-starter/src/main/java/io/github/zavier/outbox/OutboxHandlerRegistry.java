package io.github.zavier.outbox;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Maps {@code type} to all beans that can handle it. Multiple handlers per type
 * are allowed and run in the order Spring injected them ({@code @Order} /
 * {@link org.springframework.core.Ordered}); the row is deleted only when all
 * of them succeed.
 */
public class OutboxHandlerRegistry {

    private final Map<String, List<OutboxHandler>> handlers = new LinkedHashMap<>();

    public OutboxHandlerRegistry(List<OutboxHandler> handlers) {
        for (OutboxHandler handler : handlers) {
            this.handlers.computeIfAbsent(handler.type(), key -> new ArrayList<>()).add(handler);
        }
    }

    public List<OutboxHandler> find(String type) {
        return handlers.getOrDefault(type, List.of());
    }

    public List<String> types() {
        return List.copyOf(handlers.keySet());
    }
}
