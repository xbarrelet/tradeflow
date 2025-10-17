package ch.xavier.tradeflow.aggregation.health;

import ch.xavier.tradeflow.aggregation.AggregationService;
import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.management.health.indicator.HealthResult;
import jakarta.inject.Singleton;
import org.apache.kafka.streams.KafkaStreams;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * Health indicator for Kafka Streams application state.
 * Reports health based on the current state of the streams application.
 */
@Singleton
public class StreamsHealthIndicator implements HealthIndicator {

    private final AggregationService aggregationService;

    public StreamsHealthIndicator(AggregationService aggregationService) {
        this.aggregationService = aggregationService;
    }

    @Override
    public Publisher<HealthResult> getResult() {
        return Mono.fromCallable(() -> {
            KafkaStreams.State state = aggregationService.getState();
            boolean isHealthy = isHealthyState(state);

            HealthStatus healthStatus = isHealthy ? HealthStatus.UP : HealthStatus.DOWN;

            return HealthResult.builder("kafka-streams")
                    .status(healthStatus)
                    .details(Map.of(
                            "state", state.name(),
                            "running", aggregationService.isRunning()
                    ))
                    .build();
        });
    }

    private boolean isHealthyState(KafkaStreams.State state) {
        return state == KafkaStreams.State.RUNNING ||
                state == KafkaStreams.State.REBALANCING;
    }
}
