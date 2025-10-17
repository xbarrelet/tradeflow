package ch.xavier.tradeflow.gateway.publisher;

import ch.xavier.tradeflow.common.kafka.MarketEventSerializer;
import ch.xavier.tradeflow.common.models.*;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micronaut.context.annotation.Value;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

import java.util.HashMap;
import java.util.Map;

/**
 * Publishes market events to Kafka with Avro serialization using reactive KafkaSender.
 * Routes events to appropriate topics based on event type.
 */
@Singleton
public class MarketEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(MarketEventPublisher.class);

    private final KafkaSender<String, byte[]> kafkaSender;
    private final MarketEventSerializer serializer;
    private final CircuitBreaker circuitBreaker;

    // Metrics
    private final Counter eventsPublished;
    private final Counter publishErrors;
    private final Counter circuitBreakerOpen;
    private final Timer publishLatency;

    public MarketEventPublisher(
            KafkaSender<String, byte[]> kafkaSender,
            CircuitBreaker kafkaCircuitBreaker,
            MeterRegistry meterRegistry,
            @Value("${kafka.bootstrap.servers}") String bootstrapServers,
            @Value("${kafka.producers.default.schema.registry.url}") String schemaRegistryUrl,
            @Value("${kafka.producers.default.auto.register.schemas:true}") boolean autoRegisterSchemas) {
        this.kafkaSender = kafkaSender;
        this.circuitBreaker = kafkaCircuitBreaker;

        // Configure serializer with schema registry settings
        this.serializer = new MarketEventSerializer();
        Map<String, Object> serializerConfig = new HashMap<>();
        serializerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        serializerConfig.put("schema.registry.url", schemaRegistryUrl);
        serializerConfig.put("auto.register.schemas", autoRegisterSchemas);
        this.serializer.configure(serializerConfig, false);

        this.eventsPublished = Counter.builder("kafka.events.published")
                .description("Number of events published to Kafka")
                .register(meterRegistry);
        this.publishErrors = Counter.builder("kafka.events.publish.errors")
                .description("Number of Kafka publish errors")
                .register(meterRegistry);
        this.circuitBreakerOpen = Counter.builder("kafka.circuit.breaker.open")
                .description("Number of times circuit breaker prevented publish")
                .register(meterRegistry);
        this.publishLatency = Timer.builder("kafka.publish.latency")
                .description("Latency for publishing events to Kafka")
                .register(meterRegistry);
    }

    /**
     * Publishes a stream of market events to Kafka with backpressure handling.
     * Uses reactive KafkaSender for truly non-blocking operation.
     *
     * @param events Flux of market events
     * @return Flux that completes when all events are published
     */
    public Flux<Void> publishEvents(Flux<MarketEvent> events) {
        return events
                .doOnSubscribe(s -> log.info("Subscribing to market events stream"))
                .onBackpressureBuffer(10000, // Buffer up to 10k events
                        dropped -> {
                            log.warn("Dropped event due to backpressure: type={}, symbol={}",
                                    dropped.getClass().getSimpleName(), dropped.symbol());
                            publishErrors.increment();
                        })

                .filter(event -> {
                    if (!circuitBreaker.tryAcquirePermission()) {
                        log.warn("Circuit breaker is open, dropping event: type={}, symbol={}",
                                event.getClass().getSimpleName(), event.symbol());
                        circuitBreakerOpen.increment();
                        return false;
                    }
                    return true;
                })
                .map(this::createSenderRecord)

                // More real-time but less efficient to stream them directly, you lose in the network round-trip to the
                // broker, the kafka ack wait and the serialization (and protocol overhead)
//                .flatMap(senderRecord -> kafkaSender.send(Mono.just(senderRecord))

                .windowTimeout(100, java.time.Duration.ofMillis(100))
                .flatMap(window -> {
                    Timer.Sample sample = Timer.start();
                    return withLatencyTracking(kafkaSender.send(window), sample).then();
                })
                .doOnComplete(() -> log.warn("Market events stream completed"))
                .doOnCancel(() -> log.warn("Market events stream cancelled"))
                .onErrorContinue((error, event) -> {
                    log.error("Error publishing event, continuing: {}", event, error);
                    publishErrors.increment();
                });
    }

    private <T> Flux<T> withLatencyTracking(Flux<T> flux, Timer.Sample sample) {
        return flux
                .doOnNext(result -> {
                    sample.stop(publishLatency);
                    eventsPublished.increment();
                    circuitBreaker.onSuccess(0, java.util.concurrent.TimeUnit.NANOSECONDS);
                })

                .doOnError(error -> {
                    sample.stop(publishLatency);
                    log.error("Failed to publish event batch", error);
                    publishErrors.increment();
                    circuitBreaker.onError(0, java.util.concurrent.TimeUnit.NANOSECONDS, error);
                });
    }

    private SenderRecord<String, byte[], String> createSenderRecord(MarketEvent event) {
        try {
            String topic = getTopicForEvent(event);
            String key = event.symbol();

            byte[] value = serializer.serialize(topic, event);

            ProducerRecord<String, byte[]> producerRecord = new ProducerRecord<>(topic, key, value);

            return SenderRecord.create(producerRecord, key);
        } catch (Exception e) {
            log.error("Failed to create sender record for event: {}", event, e);
            publishErrors.increment();
            throw new RuntimeException("Failed to serialize event", e);
        }
    }

    private String getTopicForEvent(MarketEvent event) {
        return switch (event) {
            case Trade t -> "market.trades";
            case OrderBookUpdate o -> "market.orderbook";
            case Quote q -> "market.quotes";
            case Ticker ticker -> "market.tickers";
        };
    }
}
