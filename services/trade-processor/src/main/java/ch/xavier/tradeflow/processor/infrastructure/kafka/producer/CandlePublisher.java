package ch.xavier.tradeflow.processor.infrastructure.kafka.producer;

import ch.xavier.tradeflow.common.kafka.CandleSerializer;
import ch.xavier.tradeflow.common.models.Candle;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Value;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

import java.util.HashMap;
import java.util.Map;

/**
 * Publisher for candle events to Kafka.
 * Routes candles to different topics based on their interval (1m, 5m, 1h).
 * Uses Avro serialization with Schema Registry.
 */
@Singleton
public class CandlePublisher {

    private static final Logger LOG = LoggerFactory.getLogger(CandlePublisher.class);

    private final KafkaSender<String, byte[]> kafkaSender;
    private final String candles1mTopic;
    private final String candles5mTopic;
    private final String candles1hTopic;
    private final CandleSerializer serializer;

    public CandlePublisher(
            @Property(name = "kafka.bootstrap.servers") String bootstrapServers,
            @Value("${kafka.producers.default.schema.registry.url}") String schemaRegistryUrl,
            @Property(name = "kafka.topics.candles-1m") String candles1mTopic,
            @Property(name = "kafka.topics.candles-5m") String candles5mTopic,
            @Property(name = "kafka.topics.candles-1h") String candles1hTopic) {
        this.candles1mTopic = candles1mTopic;
        this.candles5mTopic = candles5mTopic;
        this.candles1hTopic = candles1hTopic;

        // Configure serializer with schema registry settings
        this.serializer = new CandleSerializer();
        Map<String, Object> serializerConfig = new HashMap<>();
        serializerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        serializerConfig.put("schema.registry.url", schemaRegistryUrl);
        serializerConfig.put("auto.register.schemas", true);
        this.serializer.configure(serializerConfig, false);

        // Create Kafka sender with byte array value serializer
        this.kafkaSender = KafkaProducerConfig.createCandleSender(bootstrapServers, schemaRegistryUrl);

        LOG.info("CandlePublisher initialized for topics: {}, {}, {}",
                candles1mTopic, candles5mTopic, candles1hTopic);
    }

    /**
     * Publishes a candle to the appropriate Kafka topic based on its interval.
     *
     * @param candle The candle to publish
     * @return Mono that completes when the message is sent
     */
    @CircuitBreaker(name = "kafka-producer", fallbackMethod = "publishFallback")
    public Mono<Void> publish(Candle candle) {
        return Mono.fromCallable(() -> {
                    String topic = getTopicForInterval(candle.interval());
                    byte[] serializedCandle = serializer.serialize(topic, candle);
                    return new ProducerRecord<String, byte[]>(topic, candle.symbol(), serializedCandle);
                })
                .flatMap(record -> {
                    String key = candle.symbol();
                    SenderRecord<String, byte[], String> senderRecord = SenderRecord.create(record, key);

                    return kafkaSender.send(Mono.just(senderRecord))
                            .next()
                            .doOnSuccess(result -> LOG.debug("Published {} candle for {} to partition {} offset {}",
                                    candle.interval(), key, result.recordMetadata().partition(), result.recordMetadata().offset()))
                            .then();
                })
                .onErrorResume(error -> {
                    LOG.error("Error publishing candle: {}", candle, error);
                    return Mono.error(error);
                });
    }

    /**
     * Determines the target topic based on candle interval.
     */
    private String getTopicForInterval(String interval) {
        return switch (interval) {
            case "1m" -> candles1mTopic;
            case "5m" -> candles5mTopic;
            case "1h" -> candles1hTopic;
            default -> {
                LOG.warn("Unknown interval: {}, defaulting to 1m topic", interval);
                yield candles1mTopic;
            }
        };
    }

    /**
     * Fallback method when circuit breaker is open.
     */
    private Mono<Void> publishFallback(Candle candle, Exception ex) {
        LOG.warn("Circuit breaker open, skipping publish for: {} {}", candle.symbol(), candle.interval());
        return Mono.empty();
    }

    /**
     * Closes the Kafka sender and serializer on shutdown.
     */
    public void close() {
        LOG.info("Closing Kafka sender and serializer");
        kafkaSender.close();
        serializer.close();
    }
}
