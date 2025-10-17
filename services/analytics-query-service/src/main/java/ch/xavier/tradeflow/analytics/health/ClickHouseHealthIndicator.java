package ch.xavier.tradeflow.analytics.health;

import ch.xavier.tradeflow.analytics.infrastructure.ClickHouseClient;
import io.micronaut.context.annotation.Requires;
import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.management.health.indicator.HealthResult;
import jakarta.inject.Singleton;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

import java.util.Map;

@Singleton
@Requires(property = "endpoints.health.enabled", value = "true", defaultValue = "true")
public class ClickHouseHealthIndicator implements HealthIndicator {

    private final ClickHouseClient clickHouseClient;

    public ClickHouseHealthIndicator(ClickHouseClient clickHouseClient) {
        this.clickHouseClient = clickHouseClient;
    }

    @Override
    public Publisher<HealthResult> getResult() {
        return clickHouseClient.query("SELECT 1 as health_check")
                .map(result -> HealthResult.builder("clickhouse")
                        .status(HealthStatus.UP)
                        .details(Map.of("query", "SELECT 1", "status", "connected"))
                        .build())
                .onErrorResume(error -> Mono.just(
                        HealthResult.builder("clickhouse")
                                .status(HealthStatus.DOWN)
                                .details(Map.of("error", error.getMessage()))
                                .build()
                ));
    }
}
