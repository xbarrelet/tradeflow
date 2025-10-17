package ch.xavier.tradeflow.processor.infrastructure.kafka.consumer;

import ch.xavier.tradeflow.common.models.MarketEvent;
import io.micronaut.context.annotation.Property;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Configuration for Kafka consumer using Reactor Kafka.
 */
@Singleton
public class KafkaConsumerConfig {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    private final String bootstrapServers;
    private final String groupId;
    private final String keyDeserializer;
    private final String valueDeserializer;
    private final String schemaRegistryUrl;
    private final List<String> topics;
    private final int maxPollRecords;

    public KafkaConsumerConfig(
            @Property(name = "kafka.bootstrap.servers") String bootstrapServers,
            @Property(name = "kafka.consumers.default.group.id") String groupId,
            @Property(name = "kafka.consumers.default.key.deserializer") String keyDeserializer,
            @Property(name = "kafka.consumers.default.value.deserializer") String valueDeserializer,
            @Property(name = "kafka.consumers.default.schema.registry.url") String schemaRegistryUrl,
            @Property(name = "kafka.topics.market-events") String topicsString,
            @Property(name = "kafka.consumers.default.max.poll.records", defaultValue = "500") int maxPollRecords) {
        this.bootstrapServers = bootstrapServers;
        this.groupId = groupId;
        this.keyDeserializer = keyDeserializer;
        this.valueDeserializer = valueDeserializer;
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.topics = List.of(topicsString.split(","));
        this.maxPollRecords = maxPollRecords;

        LOG.info("KafkaConsumerConfig initialized for topics '{}' with groupId '{}', bootstrapServers '{}'",
                topics, groupId, bootstrapServers);
    }

    /**
     * Creates a KafkaReceiver for consuming MarketEvent messages.
     */
    public KafkaReceiver<String, MarketEvent> createReceiver() {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
        consumerProps.put("schema.registry.url", schemaRegistryUrl);
        consumerProps.put("specific.avro.reader", true);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);

        ReceiverOptions<String, MarketEvent> receiverOptions = ReceiverOptions
                .<String, MarketEvent>create(consumerProps)
                .subscription(topics);

        return KafkaReceiver.create(receiverOptions);
    }

    public List<String> getTopics() {
        return topics;
    }

    public String getGroupId() {
        return groupId;
    }
}
