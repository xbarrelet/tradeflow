package ch.xavier.tradeflow.processor;

import ch.xavier.tradeflow.processor.infrastructure.kafka.consumer.MarketEventConsumer;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.runtime.server.event.ServerStartupEvent;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main orchestrator for the Trade Processor service.
 * Manages the lifecycle of the Kafka consumer and processing pipeline.
 */
@Singleton
public class TradeProcessor implements ApplicationEventListener<ServerStartupEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(TradeProcessor.class);

    private final MarketEventConsumer consumer;
    private volatile boolean running = false;

    public TradeProcessor(MarketEventConsumer consumer) {
        this.consumer = consumer;
    }

    @Override
    public void onApplicationEvent(ServerStartupEvent event) {
        start();
    }

    /**
     * Starts the trade processor.
     */
    public void start() {
        if (running) {
            LOG.warn("TradeProcessor already running");
            return;
        }

        LOG.info("Starting Trade Processor");

        // Consumer starts automatically via its own ApplicationEventListener
        // This method is kept for explicit control if needed

        running = true;
        LOG.info("Trade Processor started successfully");
    }

    /**
     * Stops the trade processor.
     */
    public void stop() {
        if (!running) {
            LOG.warn("TradeProcessor not running");
            return;
        }

        LOG.info("Stopping Trade Processor");
        consumer.stopConsuming();
        running = false;
        LOG.info("Trade Processor stopped");
    }

    public boolean isRunning() {
        return running && consumer.isRunning();
    }
}
