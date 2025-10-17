package ch.xavier.tradeflow.gateway.binance;

import ch.xavier.tradeflow.gateway.binance.dto.BinanceEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.websocket.WebSocketSession;
import io.micronaut.websocket.annotation.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Sinks;

/**
 * Micronaut WebSocket client for Binance streams.
 * Receives messages and publishes them to a reactive sink.
 */
@ClientWebSocket
public abstract class BinanceWebSocketClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BinanceWebSocketClient.class);

    private final ObjectMapper objectMapper;
    private final Sinks.Many<BinanceEvent> eventSink;
    private final String streamNames;

    protected BinanceWebSocketClient(
            ObjectMapper objectMapper,
            Sinks.Many<BinanceEvent> eventSink,
            String streamNames) {
        this.objectMapper = objectMapper;
        this.eventSink = eventSink;
        this.streamNames = streamNames;
    }

    @OnOpen
    public void onOpen(WebSocketSession session) {
        log.info("WebSocket connected to Binance streams: {}", streamNames);
    }

    @OnMessage
    public void onMessage(String message) {
        try {
            // Combined stream messages are wrapped: {"stream":"<streamName>","data":{...}}
            // Individual stream messages are direct: {"e":"eventType",...}
            BinanceEvent event;
            if (message.contains("\"stream\"")) {
                // Combined stream format - extract data field
                var node = objectMapper.readTree(message);
                var dataNode = node.get("data");
                event = objectMapper.treeToValue(dataNode, BinanceEvent.class);
            } else {
                // Individual stream format
                event = objectMapper.readValue(message, BinanceEvent.class);
            }

            eventSink.tryEmitNext(event);

        } catch (Exception e) {
            log.error("Failed to parse Binance message: {}", message, e);
            eventSink.tryEmitError(e);
        }
    }

    @OnClose
    public void onClose() {
        log.info("WebSocket closed for Binance streams: {}", streamNames);
    }

    @OnError
    public void onError(Throwable error) {
        log.error("WebSocket error for Binance streams: {}", streamNames, error);
        eventSink.tryEmitError(error);
    }

    public abstract void send(String message);
}
