package ch.xavier.tradeflow.processor.infrastructure.kafka.producer;

import io.micronaut.context.annotation.Property;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration for Kafka producer using Reactor Kafka.
 */
@Singleton
public class KafkaProducerConfig {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaProducerConfig.class);

    private final String bootstrapServers;
    private final String keySerializer;
    private final String valueSerializer;
    private final String schemaRegistryUrl;
    private final String enrichedTradesTopic;

    public KafkaProducerConfig(
            @Property(name = "kafka.bootstrap.servers") String bootstrapServers,
            @Property(name = "kafka.producers.default.key.serializer") String keySerializer,
            @Property(name = "kafka.producers.default.value.serializer") String valueSerializer,
            @Property(name = "kafka.producers.default.schema.registry.url") String schemaRegistryUrl,
            @Property(name = "kafka.topics.enriched-trades") String enrichedTradesTopic) {
        this.bootstrapServers = bootstrapServers;
        this.keySerializer = keySerializer;
        this.valueSerializer = valueSerializer;
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.enrichedTradesTopic = enrichedTradesTopic;

        LOG.info("KafkaProducerConfig initialized for topic '{}', bootstrapServers '{}'",
                enrichedTradesTopic, bootstrapServers);
    }

    /**
     * Creates a KafkaSender for publishing string messages.
     */
    public KafkaSender<String, String> createSender() {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
        producerProps.put("schema.registry.url", schemaRegistryUrl);
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        producerProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        producerProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        producerProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);

        SenderOptions<String, String> senderOptions = SenderOptions.create(producerProps);
        return KafkaSender.create(senderOptions);
    }

    /**
     * Creates a KafkaSender for publishing Avro-serialized messages (byte arrays).
     */
    public static KafkaSender<String, byte[]> createCandleSender(String bootstrapServers, String schemaRegistryUrl) {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerProps.put("schema.registry.url", schemaRegistryUrl);
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        producerProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        producerProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        producerProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);

        SenderOptions<String, byte[]> senderOptions = SenderOptions.create(producerProps);
        return KafkaSender.create(senderOptions);
    }

    public String getEnrichedTradesTopic() {
        return enrichedTradesTopic;
    }
}
