package ch.xavier.tradeflow.analytics.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.annotation.NonNull;

@ConfigurationProperties("clickhouse")
public record ClickHouseConfig(
        @NonNull String host,
        @NonNull Integer port,
        @NonNull String database,
        String user,
        String password,
        Integer connectionTimeout,
        Integer socketTimeout
) {
    public String getJdbcUrl() {
        return String.format("jdbc:clickhouse://%s:%d/%s", host, port, database);
    }

    public String getHttpUrl() {
        return String.format("http://%s:%d", host, port);
    }
}
