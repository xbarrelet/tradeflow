package ch.xavier.tradeflow.aggregation.config;

import io.micronaut.context.annotation.Value;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Configuration for Kafka Streams topology.
 * Provides properties for KafkaStreams instance creation.
 */
@Singleton
public class TopologyConfig {

    private static final Logger LOG = LoggerFactory.getLogger(TopologyConfig.class);

    private final KafkaStreamsConfig config;
    private final String schemaRegistryUrl;

    public TopologyConfig(
            KafkaStreamsConfig config,
            @Value("${kafka.schema.registry.url}") String schemaRegistryUrl) {
        this.config = config;
        this.schemaRegistryUrl = schemaRegistryUrl;
        LOG.info("Initializing Topology Config with application.id={}, bootstrap.servers={}, schema.registry.url={}",
                config.applicationId(), config.bootstrapServers(), schemaRegistryUrl);
    }

    /**
     * Creates Kafka Streams properties.
     */
    public Properties createStreamsProperties() {
        Properties props = new Properties();

        // Required configs
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, config.applicationId());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());

        // Default serdes
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        // Schema Registry URL (required for Avro serializers/deserializers)
        props.put("schema.registry.url", schemaRegistryUrl);

        // State directory
        props.put(StreamsConfig.STATE_DIR_CONFIG, config.stateDir());

        // Performance tuning
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, config.numStreamThreads());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, config.commitIntervalMs());
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, config.cacheSizeBuffering());

        // Processing guarantee
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, config.processingGuarantee());

        // Consumer configs
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Logging
        props.put(StreamsConfig.METRICS_RECORDING_LEVEL_CONFIG, "INFO");

        LOG.info("Kafka Streams properties configured: {}", props);
        return props;
    }
}
