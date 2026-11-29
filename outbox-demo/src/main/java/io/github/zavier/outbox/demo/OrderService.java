package io.github.zavier.outbox.demo;

import java.util.List;
import java.util.Map;

import io.github.zavier.outbox.OutboxPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final JdbcTemplate jdbc;
    private final OutboxPublisher outbox;

    public OrderService(JdbcTemplate jdbc, OutboxPublisher outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    /**
     * Business write and outbox insert share one transaction: if the order
     * cannot be completed, no task is created; if the task insert fails, the
     * order update rolls back too.
     */
    @Transactional
    public long complete(long orderId) {
        int updated = jdbc.update("""
                UPDATE orders SET status = 'COMPLETED', updated_at = now()
                WHERE id = ? AND status = 'PAID'
                """, orderId);
        if (updated == 0) {
            throw new IllegalStateException("Order " + orderId + " is not in PAID state");
        }

        return outbox.enqueue(
                "ORDER_COMPLETED",
                "order:%d:completed".formatted(orderId),
                Map.of("orderId", orderId),
                "order",
                String.valueOf(orderId));
    }

    public List<Map<String, Object>> listOrders() {
        return jdbc.queryForList("SELECT id, status FROM orders ORDER BY id");
    }
}
