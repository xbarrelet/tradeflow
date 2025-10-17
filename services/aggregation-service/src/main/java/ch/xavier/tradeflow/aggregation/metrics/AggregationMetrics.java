package ch.xavier.tradeflow.aggregation.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Metrics tracking for the aggregation service.
 * Exports metrics to Prometheus.
 */
@Singleton
public class AggregationMetrics {

    private static final Logger LOG = LoggerFactory.getLogger(AggregationMetrics.class);

    private final Counter candlesGenerated;
    private final Counter volumeSpikesDetected;
    private final Counter processingErrors;

    public AggregationMetrics(MeterRegistry meterRegistry) {
        this.candlesGenerated = Counter.builder("tradeflow.aggregation.candles.generated")
                .description("Total number of candles generated")
                .tag("service", "aggregation")
                .register(meterRegistry);

        this.volumeSpikesDetected = Counter.builder("tradeflow.aggregation.volume.spikes")
                .description("Total number of volume spikes detected")
                .tag("service", "aggregation")
                .register(meterRegistry);

        this.processingErrors = Counter.builder("tradeflow.aggregation.errors")
                .description("Total number of processing errors")
                .tag("service", "aggregation")
                .register(meterRegistry);

        LOG.info("AggregationMetrics initialized");
    }

    public void recordCandleGenerated() {
        candlesGenerated.increment();
    }

    public void recordVolumeSpike() {
        volumeSpikesDetected.increment();
    }

    public void recordError() {
        processingErrors.increment();
    }
}
