package ch.xavier.tradeflow.processor.application;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.common.models.MarketEvent;
import ch.xavier.tradeflow.common.models.Quote;
import ch.xavier.tradeflow.processor.domain.aggregation.CandleAggregator;
import ch.xavier.tradeflow.processor.infrastructure.clickhouse.repository.TradeRepository;
import ch.xavier.tradeflow.processor.infrastructure.kafka.producer.CandlePublisher;
import ch.xavier.tradeflow.processor.infrastructure.kafka.producer.EnrichedEventPublisher;
import ch.xavier.tradeflow.processor.metrics.ProcessorMetrics;
import io.micronaut.context.annotation.Property;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.kafka.receiver.ReceiverRecord;

import java.time.Duration;

/**
 * Main event processing orchestrator.
 * Coordinates the enrichment pipeline, publishing to Kafka, and batch writing to ClickHouse.
 */
@Singleton
public class EventProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(EventProcessor.class);

    private final EnrichmentPipeline enrichmentPipeline;
    private final EnrichedEventPublisher kafkaPublisher;
    private final CandlePublisher candlePublisher;
    private final CandleAggregator candleAggregator;
    private final TradeRepository tradeRepository;
    private final ProcessorMetrics metrics;

    private final int parallelism;
    private final int bufferSize;
    private final Duration bufferTimeout;

    // Sinks for quote events to enable candle aggregation
    private final Sinks.Many<Quote> quotes1mSink;
    private final Sinks.Many<Quote> quotes5mSink;
    private final Sinks.Many<Quote> quotes1hSink;

    public EventProcessor(
            EnrichmentPipeline enrichmentPipeline,
            EnrichedEventPublisher kafkaPublisher,
            CandlePublisher candlePublisher,
            CandleAggregator candleAggregator,
            TradeRepository tradeRepository,
            ProcessorMetrics metrics,
            @Property(name = "processor.enrichment.parallelism", defaultValue = "4") int parallelism,
            @Property(name = "processor.enrichment.buffer.size", defaultValue = "1000") int bufferSize,
            @Property(name = "processor.enrichment.timeout", defaultValue = "5s") Duration bufferTimeout) {
        this.enrichmentPipeline = enrichmentPipeline;
        this.kafkaPublisher = kafkaPublisher;
        this.candlePublisher = candlePublisher;
        this.candleAggregator = candleAggregator;
        this.tradeRepository = tradeRepository;
        this.metrics = metrics;
        this.parallelism = parallelism;
        this.bufferSize = bufferSize;
        this.bufferTimeout = bufferTimeout;

        // Initialize sinks for each candle interval
        this.quotes1mSink = Sinks.many().multicast().onBackpressureBuffer();
        this.quotes5mSink = Sinks.many().multicast().onBackpressureBuffer();
        this.quotes1hSink = Sinks.many().multicast().onBackpressureBuffer();

        // Start candle aggregation pipelines
        startCandleAggregation();

        LOG.info("EventProcessor initialized with parallelism={}, bufferSize={}, bufferTimeout={}",
                parallelism, bufferSize, bufferTimeout);
    }

    /**
     * Processes a single market event from a Kafka record through the enrichment pipeline.
     * Handles enrichment, Kafka publishing, and ClickHouse batch writes.
     *
     * @param record The Kafka receiver record containing the market event
     * @return Mono that completes when processing is done
     */
    public Mono<Void> process(ReceiverRecord<String, MarketEvent> record) {
        MarketEvent event = record.value();

        return enrichmentPipeline.enrich(event)
                .doOnNext(enriched -> metrics.recordEventProcessed(event))
                .onErrorResume(error -> {
                    LOG.error("Error enriching event: {}", event, error);
                    metrics.recordEnrichmentError(event.getClass().getSimpleName());
                    return Mono.empty();
                })
                // Process different event types
                .flatMap(enriched -> {
                    if (enriched instanceof EnrichedTrade enrichedTrade) {
                        // Process enriched trades
                        return Mono.zip(
                                publishToKafka(enrichedTrade),
                                writeToClickHouse(enrichedTrade)
                        ).then();
                    } else if (enriched instanceof Quote quote) {
                        // Send quotes to candle aggregation sinks
                        return processQuote(quote);
                    } else {
                        return Mono.empty();
                    }
                })
                .onErrorResume(error -> {
                    LOG.error("Error in processing pipeline for event: {}", event, error);
                    metrics.recordProcessingError();
                    return Mono.empty();
                });
    }

    /**
     * Publishes an enriched trade to Kafka.
     */
    private Mono<Void> publishToKafka(EnrichedTrade enrichedTrade) {
        return kafkaPublisher.publish(enrichedTrade)
                .doOnSuccess(v -> LOG.debug("Published enriched trade to Kafka: {}",
                        enrichedTrade.originalTrade().symbol()))
                .onErrorResume(error -> {
                    LOG.error("Failed to publish to Kafka: {}", enrichedTrade, error);
                    metrics.recordKafkaPublishError();
                    return Mono.empty();
                });
    }

    /**
     * Writes enriched trades to ClickHouse in batches.
     */
    private Mono<Void> writeToClickHouse(EnrichedTrade enrichedTrade) {
        return tradeRepository.save(enrichedTrade)
                .doOnSuccess(v -> LOG.debug("Wrote trade to ClickHouse: {}",
                        enrichedTrade.originalTrade().symbol()))
                .onErrorResume(error -> {
                    LOG.error("Failed to write to ClickHouse: {}", enrichedTrade, error);
                    metrics.recordClickHouseWriteError();
                    return Mono.empty();
                });
    }

    /**
     * Processes Quote events by sending them to the candle aggregation sinks.
     */
    private Mono<Void> processQuote(Quote quote) {
        // The 1m quote is generated in the aggregator service
        // quotes1mSink.tryEmitNext(quote);
         quotes5mSink.tryEmitNext(quote);
         quotes1hSink.tryEmitNext(quote);
        return Mono.empty();
    }

    /**
     * Starts the candle aggregation pipelines for each time interval.
     * COMMENTED OUT: Candle aggregation now handled by aggregation-service using Kafka Streams
     */
    private void startCandleAggregation() {
        // Candle aggregation moved to aggregation-service
        // This service now only enriches trades and publishes quotes for downstream aggregation

        /*
        // 1-minute candles
        candleAggregator.aggregate1mCandles(quotes1mSink.asFlux())
                .flatMap(candle -> candlePublisher.publish(candle)
                        .doOnSuccess(v -> LOG.debug("Published 1m candle for {}", candle.symbol()))
                        .onErrorResume(error -> {
                            LOG.error("Failed to publish 1m candle: {}", candle, error);
                            return Mono.empty();
                        }))
                .subscribe();

        // 5-minute candles
        candleAggregator.aggregate5mCandles(quotes5mSink.asFlux())
                .flatMap(candle -> candlePublisher.publish(candle)
                        .doOnSuccess(v -> LOG.debug("Published 5m candle for {}", candle.symbol()))
                        .onErrorResume(error -> {
                            LOG.error("Failed to publish 5m candle: {}", candle, error);
                            return Mono.empty();
                        }))
                .subscribe();

        // 1-hour candles
        candleAggregator.aggregate1hCandles(quotes1hSink.asFlux())
                .flatMap(candle -> candlePublisher.publish(candle)
                        .doOnSuccess(v -> LOG.debug("Published 1h candle for {}", candle.symbol()))
                        .onErrorResume(error -> {
                            LOG.error("Failed to publish 1h candle: {}", candle, error);
                            return Mono.empty();
                        }))
                .subscribe();

        LOG.info("Candle aggregation pipelines started for 1m, 5m, and 1h intervals");
        */

        LOG.info("Candle aggregation disabled - handled by aggregation-service");
    }
}
