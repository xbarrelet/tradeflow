package ch.xavier.tradeflow.processor.infrastructure.kafka.producer;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

/**
 * Publisher for enriched trade events to Kafka.
 * Uses circuit breaker for resilience.
 */
@Singleton
public class EnrichedEventPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(EnrichedEventPublisher.class);

    private final KafkaSender<String, String> kafkaSender;
    private final String topic;
    private final ObjectMapper objectMapper;

    public EnrichedEventPublisher(KafkaProducerConfig producerConfig, ObjectMapper objectMapper) {
        this.kafkaSender = producerConfig.createSender();
        this.topic = producerConfig.getEnrichedTradesTopic();
        this.objectMapper = objectMapper;
        LOG.info("EnrichedEventPublisher initialized for topic: {}", topic);
    }

    /**
     * Publishes an enriched trade to Kafka.
     *
     * @param enrichedTrade The enriched trade to publish
     * @return Mono that completes when the message is sent
     */
    @CircuitBreaker(name = "kafka-producer", fallbackMethod = "publishFallback")
    public Mono<Void> publish(EnrichedTrade enrichedTrade) {
        return Mono.fromCallable(() -> serializeEnrichedTrade(enrichedTrade))
                .flatMap(json -> {
                    String key = enrichedTrade.originalTrade().symbol();
                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
                    SenderRecord<String, String, String> senderRecord = SenderRecord.create(record, key);

                    return kafkaSender.send(Mono.just(senderRecord))
                            .next()
                            .doOnSuccess(result -> LOG.debug("Published enriched trade for {} to partition {} offset {}",
                                    key, result.recordMetadata().partition(), result.recordMetadata().offset()))
                            .then();
                })
                .onErrorResume(error -> {
                    LOG.error("Error publishing enriched trade: {}", enrichedTrade, error);
                    return Mono.error(error);
                });
    }

    /**
     * Serializes an enriched trade to JSON.
     */
    private String serializeEnrichedTrade(EnrichedTrade enrichedTrade) {
        try {
            return objectMapper.writeValueAsString(enrichedTrade);
        } catch (JsonProcessingException e) {
            LOG.error("Failed to serialize enriched trade: {}", enrichedTrade, e);
            throw new RuntimeException("Serialization failed", e);
        }
    }

    /**
     * Fallback method when circuit breaker is open.
     */
    private Mono<Void> publishFallback(EnrichedTrade enrichedTrade, Exception ex) {
        LOG.warn("Circuit breaker open, skipping publish for: {}", enrichedTrade.originalTrade().symbol());
        return Mono.empty();
    }

    /**
     * Closes the Kafka sender on shutdown.
     */
    public void close() {
        LOG.info("Closing Kafka sender");
        kafkaSender.close();
    }
}
