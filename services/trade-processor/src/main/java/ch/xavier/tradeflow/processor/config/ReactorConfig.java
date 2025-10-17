package ch.xavier.tradeflow.processor.config;

import io.micronaut.context.annotation.Factory;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * Configuration for Project Reactor schedulers.
 * Provides custom thread pools for different types of operations.
 */
@Factory
public class ReactorConfig {

    private static final Logger LOG = LoggerFactory.getLogger(ReactorConfig.class);

    /**
     * Scheduler for I/O operations (Kafka, ClickHouse, Redis).
     * Bounded elastic is suitable for blocking I/O with backpressure support.
     */
    @Singleton
    public Scheduler ioScheduler() {
        LOG.info("Creating I/O scheduler");
        return Schedulers.boundedElastic();
    }

    /**
     * Scheduler for CPU-intensive enrichment operations.
     * Parallel scheduler uses a fixed thread pool sized to CPU cores.
     */
    @Singleton
    public Scheduler enrichmentScheduler() {
        LOG.info("Creating enrichment scheduler");
        return Schedulers.parallel();
    }
}
