package ch.xavier.tradeflow.processor;

import io.micronaut.runtime.Micronaut;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main entry point for the Trade Processor service.
 * Consumes market events from Kafka, enriches them with analytics,
 * and persists to ClickHouse while publishing enriched events back to Kafka.
 */
public class Application {

    private static final Logger LOG = LoggerFactory.getLogger(Application.class);

    public static void main(String[] args) {
        LOG.info("Starting Trade Processor service");
        Micronaut.run(Application.class, args);
    }
}
