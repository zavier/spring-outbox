package io.github.zavier.outbox.demo;

import org.springframework.boot.CommandLineRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class DemoData implements CommandLineRunner {

    private final JdbcTemplate jdbc;

    public DemoData(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void run(String... args) {
        jdbc.update("INSERT INTO orders (id, status) VALUES (1, 'PAID') ON CONFLICT (id) DO NOTHING");
        jdbc.update("INSERT INTO orders (id, status) VALUES (2, 'PAID') ON CONFLICT (id) DO NOTHING");
        jdbc.update("INSERT INTO orders (id, status) VALUES (3, 'COMPLETED') ON CONFLICT (id) DO NOTHING");
    }
}
