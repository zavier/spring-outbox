package io.github.zavier.outbox;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "outbox")
public class OutboxProperties {

    /** Master switch for the starter. */
    private boolean enabled = true;

    /** Table name. Must be a plain identifier, no schema or quoting. */
    private String table = "outbox";

    /** Maximum rows claimed per poll. */
    private int batchSize = 10;

    /** Delay between two poll cycles. */
    private Duration pollInterval = Duration.ofSeconds(2);

    /** How long a claimed row is invisible to other instances. */
    private Duration lease = Duration.ofMinutes(2);

    /** Attempts before a task becomes DEAD. */
    private int maxAttempts = 5;

    /** First retry delay; doubles per attempt. */
    private Duration backoffBase = Duration.ofSeconds(30);

    /** Upper bound for the retry delay. */
    private Duration backoffMax = Duration.ofMinutes(16);

    /**
     * When true, only rows with an entity key are claimed. Use it for a
     * dedicated ordered queue so a forgotten entity key fails fast instead of
     * being processed out of order.
     */
    private boolean requireEntity = false;

    /** Create the table and indexes on startup. For demos and tests only. */
    private boolean initializeSchema = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public Duration getPollInterval() {
        return pollInterval;
    }

    public void setPollInterval(Duration pollInterval) {
        this.pollInterval = pollInterval;
    }

    public Duration getLease() {
        return lease;
    }

    public void setLease(Duration lease) {
        this.lease = lease;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public void setMaxAttempts(int maxAttempts) {
        this.maxAttempts = maxAttempts;
    }

    public Duration getBackoffBase() {
        return backoffBase;
    }

    public void setBackoffBase(Duration backoffBase) {
        this.backoffBase = backoffBase;
    }

    public Duration getBackoffMax() {
        return backoffMax;
    }

    public void setBackoffMax(Duration backoffMax) {
        this.backoffMax = backoffMax;
    }

    public boolean isRequireEntity() {
        return requireEntity;
    }

    public void setRequireEntity(boolean requireEntity) {
        this.requireEntity = requireEntity;
    }

    public boolean isInitializeSchema() {
        return initializeSchema;
    }

    public void setInitializeSchema(boolean initializeSchema) {
        this.initializeSchema = initializeSchema;
    }
}
