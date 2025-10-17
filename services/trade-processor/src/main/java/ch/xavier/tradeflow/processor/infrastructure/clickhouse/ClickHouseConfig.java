package ch.xavier.tradeflow.processor.infrastructure.clickhouse;

import io.micronaut.context.annotation.Property;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configuration for ClickHouse connection and batch writing.
 */
@Singleton
public class ClickHouseConfig {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseConfig.class);

    private final String url;
    private final String database;
    private final String username;
    private final String password;
    private final int batchSize;
    private final int batchTimeout;
    private final int connectionTimeout;
    private final int socketTimeout;
    private final int maxConnections;

    public ClickHouseConfig(
            @Property(name = "clickhouse.url") String url,
            @Property(name = "clickhouse.database") String database,
            @Property(name = "clickhouse.username") String username,
            @Property(name = "clickhouse.password", defaultValue = "") String password,
            @Property(name = "clickhouse.batch.size", defaultValue = "100") int batchSize,
            @Property(name = "clickhouse.batch.timeout", defaultValue = "1000") int batchTimeout,
            @Property(name = "clickhouse.connection.timeout", defaultValue = "10000") int connectionTimeout,
            @Property(name = "clickhouse.socket.timeout", defaultValue = "30000") int socketTimeout,
            @Property(name = "clickhouse.max.connections", defaultValue = "10") int maxConnections) {
        this.url = url;
        this.database = database;
        this.username = username;
        this.password = password;
        this.batchSize = batchSize;
        this.batchTimeout = batchTimeout;
        this.connectionTimeout = connectionTimeout;
        this.socketTimeout = socketTimeout;
        this.maxConnections = maxConnections;

        LOG.info("ClickHouseConfig initialized: url={}, database={}, batchSize={}, batchTimeout={}ms",
                url, database, batchSize, batchTimeout);
    }

    public String getUrl() {
        return url;
    }

    public String getDatabase() {
        return database;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public int getBatchTimeout() {
        return batchTimeout;
    }

    public int getConnectionTimeout() {
        return connectionTimeout;
    }

    public int getSocketTimeout() {
        return socketTimeout;
    }

    public int getMaxConnections() {
        return maxConnections;
    }
}
