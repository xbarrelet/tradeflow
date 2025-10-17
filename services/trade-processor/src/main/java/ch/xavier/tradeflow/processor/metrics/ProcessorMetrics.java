package ch.xavier.tradeflow.processor.metrics;

import ch.xavier.tradeflow.common.models.MarketEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Custom metrics for the Trade Processor.
 * Tracks event processing, enrichment, Kafka publishing, and ClickHouse writes.
 */
@Singleton
public class ProcessorMetrics {

    private static final Logger LOG = LoggerFactory.getLogger(ProcessorMetrics.class);

    private final MeterRegistry registry;

    // Counters
    private final Counter eventsReceivedTotal;
    private final ConcurrentMap<String, Counter> eventsProcessedByType;
    private final ConcurrentMap<String, Counter> enrichmentErrorsByType;
    private final Counter kafkaPublishErrorsTotal;
    private final Counter clickhouseWriteErrorsTotal;
    private final Counter consumerErrorsTotal;
    private final Counter processingErrorsTotal;

    // Timers
    private final Timer eventProcessingDuration;
    private final Timer enrichmentDuration;
    private final Timer clickhouseBatchWriteDuration;

    public ProcessorMetrics(MeterRegistry registry) {
        this.registry = registry;

        // Initialize counters
        this.eventsReceivedTotal = Counter.builder("processor.events.received.total")
                .description("Total number of events received from Kafka")
                .register(registry);

        this.eventsProcessedByType = new ConcurrentHashMap<>();
        this.enrichmentErrorsByType = new ConcurrentHashMap<>();

        this.kafkaPublishErrorsTotal = Counter.builder("processor.kafka.publish.errors.total")
                .description("Total number of Kafka publish errors")
                .register(registry);

        this.clickhouseWriteErrorsTotal = Counter.builder("processor.clickhouse.write.errors.total")
                .description("Total number of ClickHouse write errors")
                .register(registry);

        this.consumerErrorsTotal = Counter.builder("processor.consumer.errors.total")
                .description("Total number of Kafka consumer errors")
                .register(registry);

        this.processingErrorsTotal = Counter.builder("processor.processing.errors.total")
                .description("Total number of processing pipeline errors")
                .register(registry);

        // Initialize timers
        this.eventProcessingDuration = Timer.builder("processor.event.processing.duration")
                .description("Duration of event processing")
                .register(registry);

        this.enrichmentDuration = Timer.builder("processor.enrichment.duration")
                .description("Duration of event enrichment")
                .register(registry);

        this.clickhouseBatchWriteDuration = Timer.builder("processor.clickhouse.batch.write.duration")
                .description("Duration of ClickHouse batch writes")
                .register(registry);

        LOG.info("ProcessorMetrics initialized");
    }

    /**
     * Records that an event was received from Kafka.
     */
    public void recordEventReceived(MarketEvent event) {
        eventsReceivedTotal.increment();
    }

    /**
     * Records that an event was successfully processed.
     */
    public void recordEventProcessed(MarketEvent event) {
        String type = event.getClass().getSimpleName();
        eventsProcessedByType.computeIfAbsent(type, t ->
                Counter.builder("processor.events.processed.total")
                        .description("Total number of events processed")
                        .tag("type", t)
                        .register(registry)
        ).increment();
    }

    /**
     * Records an enrichment error.
     */
    public void recordEnrichmentError(String eventType) {
        enrichmentErrorsByType.computeIfAbsent(eventType, t ->
                Counter.builder("processor.enrichment.errors.total")
                        .description("Total number of enrichment errors")
                        .tag("type", t)
                        .register(registry)
        ).increment();
    }

    /**
     * Records a Kafka publish error.
     */
    public void recordKafkaPublishError() {
        kafkaPublishErrorsTotal.increment();
    }

    /**
     * Records a ClickHouse write error.
     */
    public void recordClickHouseWriteError() {
        clickhouseWriteErrorsTotal.increment();
    }

    /**
     * Records a Kafka consumer error.
     */
    public void recordConsumerError() {
        consumerErrorsTotal.increment();
    }

    /**
     * Records a processing pipeline error.
     */
    public void recordProcessingError() {
        processingErrorsTotal.increment();
    }

    /**
     * Times event processing duration.
     */
    public <T> T timeEventProcessing(java.util.function.Supplier<T> operation) {
        return eventProcessingDuration.record(operation);
    }

    /**
     * Times enrichment duration.
     */
    public <T> T timeEnrichment(java.util.function.Supplier<T> operation) {
        return enrichmentDuration.record(operation);
    }

    /**
     * Times ClickHouse batch write duration.
     */
    public <T> T timeClickHouseBatchWrite(java.util.function.Supplier<T> operation) {
        return clickhouseBatchWriteDuration.record(operation);
    }

    public MeterRegistry getRegistry() {
        return registry;
    }
}
