package ch.xavier.tradeflow.aggregation;

import ch.xavier.tradeflow.aggregation.config.TopologyConfig;
import ch.xavier.tradeflow.aggregation.topology.CandleAggregationTopology;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.ShutdownEvent;
import io.micronaut.runtime.server.event.ServerStartupEvent;
import jakarta.inject.Singleton;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/**
 * Main orchestrator for the Aggregation Service.
 * Manages the lifecycle of Kafka Streams application.
 */
@Singleton
public class AggregationService implements ApplicationEventListener<ServerStartupEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(AggregationService.class);

    private final TopologyConfig topologyConfig;
    private final CandleAggregationTopology candleTopology;

    private KafkaStreams kafkaStreams;
    private volatile boolean running = false;

    public AggregationService(
            TopologyConfig topologyConfig,
            CandleAggregationTopology candleTopology) {
        this.topologyConfig = topologyConfig;
        this.candleTopology = candleTopology;
    }

    @Override
    public void onApplicationEvent(ServerStartupEvent event) {
        start();
    }

    /**
     * Starts the Kafka Streams application.
     */
    public void start() {
        if (running) {
            LOG.warn("AggregationService already running");
            return;
        }

        LOG.info("Starting Aggregation Service");

        try {
            // Build topology
            StreamsBuilder builder = new StreamsBuilder();
            candleTopology.buildTopology(builder);

            // Create properties
            Properties props = topologyConfig.createStreamsProperties();

            // Create and start Kafka Streams
            kafkaStreams = new KafkaStreams(builder.build(), props);

            // Set state listener
            kafkaStreams.setStateListener((newState, oldState) -> {
                LOG.info("Kafka Streams state changed from {} to {}", oldState, newState);
            });

            // Start streams
            kafkaStreams.start();
            running = true;

            LOG.info("Aggregation Service started successfully");
            LOG.info("Topology description:\n{}", kafkaStreams.toString());

        } catch (Exception e) {
            LOG.error("Failed to start Aggregation Service", e);
            throw new RuntimeException("Failed to start Kafka Streams", e);
        }
    }

    /**
     * Stops the Kafka Streams application gracefully.
     */
    public void stop() {
        if (!running) {
            LOG.warn("AggregationService not running");
            return;
        }

        LOG.info("Stopping Aggregation Service");

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
            LOG.info("Kafka Streams closed");
        }

        running = false;
        LOG.info("Aggregation Service stopped");
    }

    /**
     * Handles application shutdown.
     */
    public void onShutdown(ShutdownEvent event) {
        stop();
    }

    public boolean isRunning() {
        return running && kafkaStreams != null &&
                (kafkaStreams.state() == KafkaStreams.State.RUNNING ||
                        kafkaStreams.state() == KafkaStreams.State.REBALANCING);
    }

    public KafkaStreams.State getState() {
        return kafkaStreams != null ? kafkaStreams.state() : KafkaStreams.State.NOT_RUNNING;
    }

    public KafkaStreams getKafkaStreams() {
        return kafkaStreams;
    }
}
