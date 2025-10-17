package ch.xavier.tradeflow.gateway.binance;

import ch.xavier.tradeflow.gateway.binance.dto.BinanceEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.client.WebsocketClientSpec;

import java.net.URI;
import java.time.Duration;

/**
 * Reactive WebSocket client using Reactor Netty for Binance streams.
 */
public class ReactiveWebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(ReactiveWebSocketClient.class);
    private static final Duration PING_INTERVAL = Duration.ofSeconds(30); // Send ping every 30 seconds

    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public ReactiveWebSocketClient(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.create()
                .compress(true);
    }

    /**
     * Connects to a WebSocket URL and returns a Flux of BinanceEvents.
     *
     * @param url WebSocket URL
     * @param streamNames Stream names for logging
     * @return Flux of Binance events
     */
    public Flux<BinanceEvent> connect(String url, String streamNames) {
        URI uri = URI.create(url);

        WebsocketClientSpec spec = WebsocketClientSpec.builder()
                .maxFramePayloadLength(65536)
                .handlePing(true)
                .build();

        return httpClient
                .websocket(spec)
                .uri(uri)
                .handle((inbound, outbound) -> {
                    log.info("Establishing WebSocket connection: [{}]", streamNames.replace("/", ", "));

                    // Send periodic ping frames to keep connection alive
                    // Binance closes connections that don't receive any messages for ~2 minutes
                    Mono<Void> heartbeat = outbound
                            .sendObject(
                                    Flux.interval(PING_INTERVAL)
                                            .map(tick -> new PingWebSocketFrame())
                            )
                            .then()
                            .doOnError(e -> log.error("Error sending ping frames for {}: {}", streamNames, e.getMessage()));

                    Flux<BinanceEvent> inboundFlux = inbound
                            .receiveFrames()
                            .ofType(TextWebSocketFrame.class)
                            .map(TextWebSocketFrame::text)
                            .flatMap(this::parseEvent)
                            .doOnSubscribe(s -> log.info("WebSocket connected and subscribed: [{}]", streamNames.replace("/", ", ")))
                            .doOnError(e -> log.error("WebSocket error for {}: {}", streamNames, e.getMessage(), e))
                            .doFinally(signal -> log.warn("WebSocket connection closed for {} with signal: {}", streamNames, signal));

                    // Merge heartbeat and inbound streams
                    return Flux.merge(inboundFlux, heartbeat.thenMany(Flux.empty()));
                })
                .doOnError(e -> log.error("Failed to connect to WebSocket {}: {}", url, e.getMessage(), e));
    }

    private Mono<BinanceEvent> parseEvent(String message) {
        return Mono.fromCallable(() -> {
            try {
                // Combined stream messages are wrapped: {"stream":"<streamName>","data":{...}}
                // Individual stream messages are direct: {"e":"eventType",...}

                if (message.contains("\"stream\"")) {
                    var rootNode = objectMapper.readTree(message);
                    var dataNode = rootNode.get("data");
                    var streamName = rootNode.get("stream").asText();

                    String eventType = extractEventType(streamName);

                    // Some streams (like bookTicker) don't include 'e' and 'E' fields
                    // We need to inject them for proper deserialization
                    if (dataNode.isObject() && !dataNode.has("e")) {
                        var objectNode = (com.fasterxml.jackson.databind.node.ObjectNode) dataNode;
                        objectNode.put("e", eventType);

                        // If no event time, use current timestamp
                        if (!objectNode.has("E")) {
                            objectNode.put("E", System.currentTimeMillis());
                        }
                    }

                    return objectMapper.treeToValue(dataNode, BinanceEvent.class);
                } else {
                    return objectMapper.readValue(message, BinanceEvent.class);
                }
            } catch (Exception e) {
                log.error("Failed to parse Binance message: {}", message, e);
                throw new RuntimeException("Failed to parse message", e);
            }
        });
    }

    private String extractEventType(String streamName) {
        // Stream name format: "symbol@eventType" (e.g., "ethusdt@bookTicker")
        int atIndex = streamName.indexOf('@');
        if (atIndex > 0 && atIndex < streamName.length() - 1) {
            return streamName.substring(atIndex + 1);
        }
        return streamName;
    }

    private String extractSymbol(BinanceEvent event) {
        try {
            return switch (event) {
                case ch.xavier.tradeflow.gateway.binance.dto.BinanceAggTradeEvent e -> e.symbol();
                case ch.xavier.tradeflow.gateway.binance.dto.BinanceBookTickerEvent e -> e.symbol();
                case ch.xavier.tradeflow.gateway.binance.dto.BinanceKlineEvent e -> e.symbol();
                case ch.xavier.tradeflow.gateway.binance.dto.Binance24hrTickerEvent e -> e.symbol();
                default -> "unknown";
            };
        } catch (Exception e) {
            return "unknown";
        }
    }
}
