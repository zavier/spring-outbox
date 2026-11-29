package io.github.zavier.outbox.demo;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.zavier.outbox.OutboxHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class NotificationHandler implements OutboxHandler {

    private static final Logger log = LoggerFactory.getLogger(NotificationHandler.class);

    @Override
    public String type() {
        return "ORDER_COMPLETED";
    }

    @Override
    public void handle(JsonNode payload) {
        long orderId = payload.path("orderId").asLong();
        // Replace with the real SMS / push / email call. Keep it idempotent:
        // the task can be delivered more than once.
        log.info("[demo] order {} completed, sending notification", orderId);
    }
}
