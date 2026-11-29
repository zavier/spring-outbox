package io.github.zavier.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers(disabledWithoutDocker = true)
class OutboxRepositoryTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static JdbcTemplate jdbc;
    static OutboxRepository repository;

    @BeforeAll
    static void setUp() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        jdbc = new JdbcTemplate(dataSource);
        new OutboxSchemaInitializer(jdbc, "outbox").initialize();
        repository = new OutboxRepository(jdbc, "outbox");
    }

    @BeforeEach
    void clean() {
        jdbc.update("TRUNCATE outbox RESTART IDENTITY");
    }

    @Test
    void claimThenDelete() {
        long id = repository.insert("TEST", "k1", "{\"a\":1}", null, null);
        assertTrue(id > 0);

        List<OutboxTask> claimed = repository.claim(10, 60, false);
        assertEquals(1, claimed.size());
        assertEquals(id, claimed.get(0).id());
        assertEquals("TEST", claimed.get(0).type());
        assertEquals(1, claimed.get(0).attempts());
        assertEquals(5, claimed.get(0).maxAttempts());

        repository.delete(id);
        assertTrue(repository.claim(10, 60, false).isEmpty());
    }

    @Test
    void dedupeKeyIsIdempotent() {
        long first = repository.insert("TEST", "same-key", "{}", null, null);
        long second = repository.insert("TEST", "same-key", "{}", null, null);

        assertTrue(first > 0);
        assertEquals(-1L, second);
        assertEquals(1, repository.countByStatus("PENDING"));
    }

    @Test
    void laterTaskOfSameEntityWaitsForEarlierOne() {
        long first = repository.insert("ORDER", "o1", "{}", "order", "1");
        long second = repository.insert("ORDER", "o2", "{}", "order", "1");

        List<OutboxTask> claimed = repository.claim(10, 60, false);
        assertEquals(1, claimed.size());
        assertEquals(first, claimed.get(0).id());

        // The first row is still PENDING (claimed + leased), so the second waits.
        assertTrue(repository.claim(10, 60, false).isEmpty());

        repository.delete(first);
        List<OutboxTask> next = repository.claim(10, 60, false);
        assertEquals(1, next.size());
        assertEquals(second, next.get(0).id());
    }

    @Test
    void requireEntitySkipsUnkeyedTasks() {
        repository.insert("NOTIFY", "n1", "{}", null, null);

        assertTrue(repository.claim(10, 60, true).isEmpty());
        assertEquals(1, repository.claim(10, 60, false).size());
    }

    @Test
    void sweepMarksExhaustedRowsAsDead() {
        repository.insert("TEST", "dead-1", "{}", null, null);
        jdbc.update("UPDATE outbox SET attempts = max_attempts, locked_until = NULL");

        assertEquals(1, repository.sweepExhausted());
        assertEquals(1, repository.countByStatus("DEAD"));

        long id = jdbc.queryForObject("SELECT id FROM outbox", Long.class);
        assertEquals(1, repository.requeueDead(id));
        assertEquals(1, repository.countByStatus("PENDING"));
    }

    @Test
    void backoffPushesNextAttemptIntoTheFuture() {
        long id = repository.insert("TEST", "b1", "{}", null, null);
        repository.claim(10, 60, false);
        repository.backoff(id, 300, "boom");

        assertTrue(repository.claim(10, 60, false).isEmpty());

        Long delay = jdbc.queryForObject(
                "SELECT EXTRACT(EPOCH FROM next_at - now())::bigint FROM outbox WHERE id = ?",
                Long.class, id);
        assertTrue(delay != null && delay >= 295 && delay <= 305, "expected ~300s, got " + delay);
    }

    @Test
    void multipleHandlersForOneTypeRunInOrder() {
        repository.insert("MULTI", "multi-1", "{}", null, null);

        List<String> calls = new ArrayList<>();
        OutboxPoller poller = poller(new OutboxHandlerRegistry(List.of(
                handler("MULTI", payload -> calls.add("first")),
                handler("MULTI", payload -> calls.add("second")))));

        assertEquals(1, poller.pollOnce());
        assertEquals(List.of("first", "second"), calls);
        assertEquals(0, repository.countByStatus("PENDING"));
    }

    @Test
    void aFailingHandlerKeepsTheWholeTaskForRetry() {
        repository.insert("MULTI", "multi-2", "{}", null, null);

        List<String> calls = new ArrayList<>();
        OutboxPoller poller = poller(new OutboxHandlerRegistry(List.of(
                handler("MULTI", payload -> calls.add("ok")),
                handler("MULTI", payload -> {
                    calls.add("boom");
                    throw new IllegalStateException("boom");
                }))));

        assertEquals(1, poller.pollOnce());
        assertEquals(List.of("ok", "boom"), calls);
        assertEquals(1, repository.countByStatus("PENDING"));
        assertEquals(1, jdbc.queryForObject("SELECT attempts FROM outbox", Integer.class));

        // The row is in backoff, so the next poll claims nothing.
        assertEquals(0, poller.pollOnce());
    }

    @Test
    void configuredMaxAttemptsIsWrittenToNewRows() {
        OutboxRepository custom = new OutboxRepository(jdbc, "outbox", 2);
        custom.insert("TEST", "max-2", "{}", null, null);

        assertEquals(2, jdbc.queryForObject("SELECT max_attempts FROM outbox", Integer.class));
    }

    @Test
    void claimStopsAtTheRowMaxAttempts() {
        OutboxRepository custom = new OutboxRepository(jdbc, "outbox", 2);
        custom.insert("TEST", "max-3", "{}", null, null);

        assertEquals(1, custom.claim(10, 60, false).size());
        jdbc.update("UPDATE outbox SET locked_until = NULL");
        assertEquals(1, custom.claim(10, 60, false).size());
        jdbc.update("UPDATE outbox SET locked_until = NULL");
        assertEquals(0, custom.claim(10, 60, false).size());
    }

    private static OutboxPoller poller(OutboxHandlerRegistry registry) {
        return new OutboxPoller(repository, registry, new ObjectMapper(), new OutboxProperties());
    }

    private static OutboxHandler handler(String type, HandlerBody body) {
        return new OutboxHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public void handle(JsonNode payload) throws Exception {
                body.run(payload);
            }
        };
    }

    @FunctionalInterface
    private interface HandlerBody {
        void run(JsonNode payload) throws Exception;
    }
}
