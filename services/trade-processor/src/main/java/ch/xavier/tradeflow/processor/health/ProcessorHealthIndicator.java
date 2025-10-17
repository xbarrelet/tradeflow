package ch.xavier.tradeflow.processor.health;

import ch.xavier.tradeflow.processor.infrastructure.clickhouse.ClickHouseReactiveClient;
import ch.xavier.tradeflow.processor.infrastructure.kafka.consumer.MarketEventConsumer;
import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.management.health.indicator.HealthResult;
import jakarta.inject.Singleton;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;

/**
 * Health indicator for the Trade Processor.
 * Reports the status of Kafka consumer, ClickHouse connection, and processing state.
 */
@Singleton
public class ProcessorHealthIndicator implements HealthIndicator {

    private static final Logger LOG = LoggerFactory.getLogger(ProcessorHealthIndicator.class);

    private final MarketEventConsumer consumer;
    private final ClickHouseReactiveClient clickHouseClient;

    public ProcessorHealthIndicator(
            MarketEventConsumer consumer,
            ClickHouseReactiveClient clickHouseClient) {
        this.consumer = consumer;
        this.clickHouseClient = clickHouseClient;
    }

    @Override
    public Publisher<HealthResult> getResult() {
        return Mono.zip(
                checkKafkaConsumer(),
                checkClickHouse()
        ).map(tuple -> {
            boolean kafkaHealthy = tuple.getT1();
            boolean clickHouseHealthy = tuple.getT2();

            Map<String, Object> details = new HashMap<>();
            details.put("kafka.consumer.running", kafkaHealthy);
            details.put("clickhouse.connected", clickHouseHealthy);

            HealthStatus status = kafkaHealthy && clickHouseHealthy
                    ? HealthStatus.UP
                    : HealthStatus.DOWN;

            return HealthResult.builder("trade-processor", status)
                    .details(details)
                    .build();
        }).onErrorResume(error -> {
            LOG.error("Error checking health", error);
            return Mono.just(HealthResult.builder("trade-processor", HealthStatus.DOWN)
                    .details(Map.of("error", error.getMessage()))
                    .build());
        });
    }

    /**
     * Checks if the Kafka consumer is running.
     */
    private Mono<Boolean> checkKafkaConsumer() {
        return Mono.fromCallable(consumer::isRunning);
    }

    /**
     * Checks if ClickHouse is reachable.
     */
    private Mono<Boolean> checkClickHouse() {
        return clickHouseClient.ping()
                .onErrorReturn(false);
    }
}
