package ch.xavier.tradeflow.processor.infrastructure.kafka.consumer;

import ch.xavier.tradeflow.common.models.MarketEvent;
import ch.xavier.tradeflow.processor.application.EventProcessor;
import ch.xavier.tradeflow.processor.metrics.ProcessorMetrics;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.runtime.server.event.ServerStartupEvent;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;

import java.time.Duration;

/**
 * Reactive Kafka consumer for MarketEvent messages.
 * Starts consuming automatically when the application starts.
 */
@Singleton
public class MarketEventConsumer implements ApplicationEventListener<ServerStartupEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(MarketEventConsumer.class);

    private final KafkaConsumerConfig consumerConfig;
    private final EventProcessor eventProcessor;
    private final ProcessorMetrics metrics;

    private Disposable consumerDisposable;
    private volatile boolean running = false;

    public MarketEventConsumer(
            KafkaConsumerConfig consumerConfig,
            EventProcessor eventProcessor,
            ProcessorMetrics metrics) {
        this.consumerConfig = consumerConfig;
        this.eventProcessor = eventProcessor;
        this.metrics = metrics;
    }

    @Override
    public void onApplicationEvent(ServerStartupEvent event) {
        startConsuming();
    }

    /**
     * Starts consuming messages from Kafka.
     */
    public void startConsuming() {
        if (running) {
            LOG.warn("Consumer already running");
            return;
        }

        LOG.info("Starting Kafka consumer for topics: {}", consumerConfig.getTopics());

        KafkaReceiver<String, MarketEvent> receiver = consumerConfig.createReceiver();

        consumerDisposable = receiver.receive()
                .doOnNext(record -> LOG.debug("Received event: key={}, partition={}, offset={}",
                        record.key(), record.partition(), record.offset()))
                .doOnNext(record -> metrics.recordEventReceived(record.value()))
                // Process event and acknowledge offset after successful processing
                .concatMap(record ->
                        eventProcessor.process(record)
                                .doOnSuccess(v -> record.receiverOffset().acknowledge())
                                .doOnError(error -> LOG.error("Failed to process record at offset {}, will not acknowledge",
                                        record.offset(), error))
                                .onErrorResume(error -> Mono.empty()) // Skip failed records
                )
                // Error handling
                .doOnError(error -> {
                    LOG.error("Error in Kafka consumer", error);
                    metrics.recordConsumerError();
                })
                .retryWhen(reactor.util.retry.Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(5))
                        .maxBackoff(Duration.ofMinutes(1))
                        .doBeforeRetry(signal ->
                                LOG.warn("Retrying Kafka consumer after error, attempt: {}",
                                        signal.totalRetries())))
                .subscribe(
                        null,
                        error -> LOG.error("Fatal error in Kafka consumer", error),
                        () -> LOG.info("Kafka consumer completed")
                );

        running = true;
        LOG.info("Kafka consumer started successfully");
    }

    /**
     * Stops consuming messages.
     */
    public void stopConsuming() {
        if (!running) {
            LOG.warn("Consumer not running");
            return;
        }

        LOG.info("Stopping Kafka consumer");
        if (consumerDisposable != null && !consumerDisposable.isDisposed()) {
            consumerDisposable.dispose();
        }
        running = false;
        LOG.info("Kafka consumer stopped");
    }

    public boolean isRunning() {
        return running;
    }
}
