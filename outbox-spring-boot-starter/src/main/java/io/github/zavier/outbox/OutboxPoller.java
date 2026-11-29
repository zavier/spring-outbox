package io.github.zavier.outbox;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Polls the outbox on a single daemon thread. Every instance of the application
 * runs one; {@code FOR UPDATE SKIP LOCKED} makes that safe.
 *
 * <p>Implements {@link SmartLifecycle} so polling starts after every singleton
 * (including the schema initializer) is ready, and stops first on shutdown.
 */
public class OutboxPoller implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxRepository repository;
    private final OutboxHandlerRegistry registry;
    private final ObjectMapper objectMapper;
    private final OutboxProperties properties;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private ScheduledExecutorService executor;

    public OutboxPoller(OutboxRepository repository,
                        OutboxHandlerRegistry registry,
                        ObjectMapper objectMapper,
                        OutboxProperties properties) {
        this.repository = repository;
        this.registry = registry;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        long interval = Math.max(properties.getPollInterval().toMillis(), 100);
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "outbox-poller");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::safePoll, 0, interval, TimeUnit.MILLISECONDS);
        log.info("Outbox poller started: interval={}ms, batchSize={}, requireEntity={}",
                interval, properties.getBatchSize(), properties.isRequireEntity());
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
            executor = null;
        }
        log.info("Outbox poller stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    private void safePoll() {
        try {
            pollOnce();
        } catch (Exception e) {
            log.error("Outbox poll failed", e);
        }
    }

    /** Exposed for tests and for hosts that want to drive polling themselves. */
    public int pollOnce() {
        long leaseSeconds = Math.max(properties.getLease().toSeconds(), 1);
        List<OutboxTask> tasks = repository.claim(
                properties.getBatchSize(), leaseSeconds, properties.isRequireEntity());
        for (OutboxTask task : tasks) {
            process(task);
        }
        repository.sweepExhausted();
        return tasks.size();
    }

    private void process(OutboxTask task) {
        List<OutboxHandler> handlers = registry.find(task.type());
        if (handlers.isEmpty()) {
            log.error("No OutboxHandler for type '{}' (task {}); delaying", task.type(), task.id());
            repository.backoff(task.id(), properties.getBackoffMax().toSeconds(),
                    "No handler registered for type " + task.type());
            return;
        }
        try {
            JsonNode payload = objectMapper.readTree(task.payload());
            for (OutboxHandler handler : handlers) {
                handler.handle(payload);
            }
            repository.delete(task.id());
        } catch (PermanentFailureException e) {
            log.warn("Task {} ({}) failed permanently: {}", task.id(), task.type(), e.getMessage());
            repository.markDead(task.id(), e.getMessage());
        } catch (Exception e) {
            if (task.attempts() >= properties.getMaxAttempts()) {
                log.warn("Task {} ({}) exhausted {} attempts; marking DEAD: {}",
                        task.id(), task.type(), task.attempts(), e.getMessage());
                repository.markDead(task.id(), e.getMessage());
            } else {
                long delay = backoffSeconds(task.attempts());
                log.warn("Task {} ({}) failed; retrying in {}s: {}",
                        task.id(), task.type(), delay, e.getMessage());
                repository.backoff(task.id(), delay, e.getMessage());
            }
        }
    }

    private long backoffSeconds(int attempts) {
        long base = Math.max(properties.getBackoffBase().toSeconds(), 1);
        long max = Math.max(properties.getBackoffMax().toSeconds(), base);
        int exponent = Math.min(Math.max(attempts - 1, 0), 20);
        long delay = base * (1L << exponent);
        return Math.min(delay, max);
    }
}
