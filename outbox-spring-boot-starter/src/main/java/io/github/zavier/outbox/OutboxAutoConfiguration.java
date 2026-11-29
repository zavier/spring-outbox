package io.github.zavier.outbox;

import java.util.List;

import javax.sql.DataSource;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

@AutoConfiguration(after = {DataSourceAutoConfiguration.class, JdbcTemplateAutoConfiguration.class})
@ConditionalOnClass({JdbcTemplate.class, ObjectMapper.class})
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(prefix = "outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public OutboxRepository outboxRepository(JdbcTemplate jdbcTemplate, OutboxProperties properties) {
        return new OutboxRepository(jdbcTemplate, properties.getTable(), properties.getMaxAttempts());
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxPublisher outboxPublisher(OutboxRepository repository, ObjectMapper objectMapper) {
        return new OutboxPublisher(repository, objectMapper);
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxHandlerRegistry outboxHandlerRegistry(List<OutboxHandler> handlers) {
        return new OutboxHandlerRegistry(handlers);
    }F

    @Bean
    @ConditionalOnMissingBean
    public OutboxPoller outboxPoller(OutboxRepository repository,
                                     OutboxHandlerRegistry registry,
                                     ObjectMapper objectMapper,
                                     OutboxProperties properties) {
        return new OutboxPoller(repository, registry, objectMapper, properties);
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "outbox", name = "initialize-schema", havingValue = "true")
    public OutboxSchemaInitializer outboxSchemaInitializer(JdbcTemplate jdbcTemplate, OutboxProperties properties) {
        return new OutboxSchemaInitializer(jdbcTemplate, properties.getTable());
    }
}
