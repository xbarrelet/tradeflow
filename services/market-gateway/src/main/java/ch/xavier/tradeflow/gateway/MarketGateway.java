package ch.xavier.tradeflow.gateway;

import ch.xavier.tradeflow.common.models.MarketEvent;
import ch.xavier.tradeflow.gateway.connector.ExchangeConnector;
import ch.xavier.tradeflow.gateway.publisher.MarketEventPublisher;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.runtime.server.event.ServerStartupEvent;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Main gateway orchestrator that connects to exchanges and publishes events to Kafka.
 * Starts automatically when the application starts.
 */
@Singleton
public class MarketGateway implements ApplicationEventListener<ServerStartupEvent> {

    private static final Logger log = LoggerFactory.getLogger(MarketGateway.class);

    private final List<ExchangeConnector> connectors;
    private final MarketEventPublisher publisher;
    private final List<Disposable> subscriptions = new CopyOnWriteArrayList<>();

    public MarketGateway(
            List<ExchangeConnector> connectors,
            MarketEventPublisher publisher) {
        this.connectors = connectors;
        this.publisher = publisher;
    }

    @Override
    public void onApplicationEvent(ServerStartupEvent event) {
        log.info("Starting Market Gateway with {} exchange connector(s)", connectors.size());
        start();
    }

    /**
     * Starts the gateway by connecting to all exchanges and publishing events.
     */
    public void start() {
        log.info("Market Gateway starting with {} connector(s)", connectors.size());

        connectors.forEach(connector -> {
            log.info("Starting connector for exchange: {}", connector.getExchangeName());

            try {
                Flux<MarketEvent> events = connector.connect();

                Disposable subscription = publisher.publishEvents(events)
                        .doOnSubscribe(s -> log.info("Successfully subscribed to {} events stream", connector.getExchangeName()))
                        .doOnError(error -> log.error("Error in {} event stream: {}", connector.getExchangeName(), error.getMessage(), error))
                        .doFinally(signal -> log.error("{} event stream terminated with signal: {}", connector.getExchangeName(), signal))
                        .subscribe(
                                null, // onNext (handled in publisher)
                                error -> log.error("Fatal error in {} subscription: {}", connector.getExchangeName(), error.getMessage(), error),
                                () -> log.warn("{} event stream completed", connector.getExchangeName())
                        );

                subscriptions.add(subscription);

                log.info("Successfully started {} connector, subscription active: {}", connector.getExchangeName(), !subscription.isDisposed());

            } catch (Exception e) {
                log.error("Failed to start connector for {}: {}", connector.getExchangeName(), e.getMessage(), e);
            }
        });

        log.info("Market Gateway started successfully with {} active subscription(s)", subscriptions.size());
    }

    /**
     * Stops the gateway and disconnects from all exchanges.
     */
    public void stop() {
        log.info("Stopping Market Gateway");

        subscriptions.forEach(subscription -> {
            if (!subscription.isDisposed()) {
                subscription.dispose();
            }
        });
        subscriptions.clear();

        connectors.forEach(connector -> {
            try {
                log.info("Disconnecting from {}", connector.getExchangeName());
                connector.disconnect();
            } catch (Exception e) {
                log.error("Error disconnecting from {}", connector.getExchangeName(), e);
            }
        });

        log.info("Market Gateway stopped");
    }

    /**
     * Returns the list of active exchange connectors.
     */
    public List<ExchangeConnector> getConnectors() {
        return List.copyOf(connectors);
    }

    /**
     * Returns true if the gateway is running.
     */
    public boolean isRunning() {
        return !subscriptions.isEmpty() && subscriptions.stream().anyMatch(s -> !s.isDisposed());
    }
}
