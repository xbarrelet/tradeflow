package ch.xavier.tradeflow.gateway.binance;

import ch.xavier.tradeflow.common.models.MarketEvent;
import ch.xavier.tradeflow.gateway.binance.dto.BinanceEvent;
import ch.xavier.tradeflow.gateway.binance.mapper.BinanceEventMapper;
import ch.xavier.tradeflow.gateway.config.StreamConfig;
import ch.xavier.tradeflow.gateway.connector.ExchangeConnector;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micronaut.context.annotation.Requirements;
import io.micronaut.context.annotation.Requires;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Binance WebSocket connector implementation.
 * Manages one connection per symbol with combined streams.
 * Only created when symbols are configured.
 */
@Singleton
@Requires(property = "binance.symbols[0].symbol")
public class BinanceConnector implements ExchangeConnector {

    private static final Logger log = LoggerFactory.getLogger(BinanceConnector.class);
    private static final String EXCHANGE_NAME = "BINANCE";

    private final StreamConfig config;
    private final BinanceEventMapper eventMapper;
    private final ReactiveWebSocketClient webSocketClient;
    private final AtomicBoolean connected = new AtomicBoolean(false);

    // Metrics
    private final Counter eventsReceived;
    private final Counter eventsMapped;
    private final Counter mappingErrors;
    private final Timer eventLatency;

    private Flux<MarketEvent> eventFlux;

    public BinanceConnector(
            StreamConfig config,
            BinanceEventMapper eventMapper,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.config = config;
        this.eventMapper = eventMapper;
        this.webSocketClient = new ReactiveWebSocketClient(objectMapper);

        // Initialize metrics
        this.eventsReceived = Counter.builder("binance.events.received")
                .description("Number of events received from Binance WebSocket")
                .register(meterRegistry);
        this.eventsMapped = Counter.builder("binance.events.mapped")
                .description("Number of events successfully mapped to domain models")
                .register(meterRegistry);
        this.mappingErrors = Counter.builder("binance.events.mapping.errors")
                .description("Number of event mapping errors")
                .register(meterRegistry);
        this.eventLatency = Timer.builder("binance.event.latency")
                .description("Latency between Binance event time and processing time")
                .register(meterRegistry);
    }

    @Override
    public Flux<MarketEvent> connect() {
        if (connected.compareAndSet(false, true)) {
            // Create one Flux per symbol
            List<Flux<MarketEvent>> symbolFluxes = config.getSymbols().stream()
                    .map(this::createSymbolFlux)
                    .toList();

            // Merge all symbol fluxes into one
            eventFlux = Flux.merge(symbolFluxes)
                    .doOnSubscribe(s -> log.info("Started streaming from Binance"))
                    .doOnError(e -> log.error("Error in Binance stream", e))
                    .doFinally(signal -> {
                        log.info("Binance stream terminated with signal: {}", signal);
                        connected.set(false);
                    })
                    .share(); // Share the flux among multiple subscribers

            return eventFlux;
        } else {
            log.warn("Already connected to Binance");
            return eventFlux != null ? eventFlux : Flux.empty();
        }
    }

    private Flux<MarketEvent> createSymbolFlux(StreamConfig.SymbolConfig symbolConfig) {
        String symbol = symbolConfig.getSymbol().toLowerCase();
        List<String> streams = symbolConfig.getStreams();

        // Build combined stream URL
        String streamParams = streams.stream()
                .map(stream -> symbol + "@" + stream)
                .collect(Collectors.joining("/"));

        String url = config.getBaseUrl() + "/stream?streams=" + streamParams;

        return Flux.defer(() -> {
            log.info("Creating WebSocket flux for symbol: {} with streams: {}", symbol, streams);
            try {
                // Connect to WebSocket
                return connectWebSocket(url, streamParams)
                        .doOnNext(event -> eventsReceived.increment())
                        .map(this::mapToDomain)
                        .doOnNext(event -> {
                            eventsMapped.increment();
                            recordLatency(event);
                        })
                        .onErrorResume(error -> {
                            log.error("Error processing event from {}: {}", symbol, error.getMessage(), error);
                            mappingErrors.increment();
                            return Flux.empty(); // Skip error and continue
                        });
            } catch (Exception e) {
                log.error("Failed to create WebSocket connection for {}", symbol, e);
                return Flux.error(e);
            }
        })
        .retryWhen(createRetrySpec(symbolConfig.getSymbol()))
        .repeatWhen(repeat -> repeat
                .delayElements(config.getReconnect().getInitialBackoff())
                .doOnNext(l -> log.warn("WebSocket stream completed for {}, reconnecting in {}...", symbol, config.getReconnect().getInitialBackoff())));
    }

    private Flux<BinanceEvent> connectWebSocket(String url, String streamNames) {
        log.debug("Connecting to WebSocket: {}", url);
        return webSocketClient.connect(url, streamNames);
    }

    private MarketEvent mapToDomain(BinanceEvent event) {
        try {
            return eventMapper.toDomain(event);
        } catch (Exception e) {
            log.error("Failed to map Binance event to domain: {}", event, e);
            throw e;
        }
    }

    private void recordLatency(MarketEvent event) {
        long latencyMs = Duration.between(event.eventTime(), Instant.now()).toMillis();
        eventLatency.record(Duration.ofMillis(latencyMs));
    }

    private Retry createRetrySpec(String symbol) {
        StreamConfig.ReconnectConfig reconnect = config.getReconnect();

        return Retry.backoff(reconnect.getMaxAttempts(), reconnect.getInitialBackoff())
                .maxBackoff(reconnect.getMaxBackoff())
                .doBeforeRetry(signal ->
                    log.warn("Reconnecting to Binance for symbol {} (attempt {}/{})",
                            symbol,
                            signal.totalRetries() + 1,
                            reconnect.getMaxAttempts())
                )
                .onRetryExhaustedThrow((spec, signal) -> {
                    log.error("Max reconnection attempts reached for symbol {}", symbol);
                    return signal.failure();
                });
    }

    @Override
    @PreDestroy
    public void disconnect() {
        if (connected.compareAndSet(true, false)) {
            log.info("Disconnecting from Binance WebSocket");
            // Cleanup will happen via the Flux lifecycle
        }
    }

    @Override
    public String getExchangeName() {
        return EXCHANGE_NAME;
    }

    @Override
    public boolean isConnected() {
        return connected.get();
    }
}
