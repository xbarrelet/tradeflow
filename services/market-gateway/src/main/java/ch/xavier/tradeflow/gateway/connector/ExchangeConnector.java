package ch.xavier.tradeflow.gateway.connector;

import ch.xavier.tradeflow.common.models.MarketEvent;
import reactor.core.publisher.Flux;

/**
 * Interface for connecting to exchange WebSocket streams and receiving market events.
 * Implementations handle exchange-specific connection logic, reconnection, and event mapping.
 */
public interface ExchangeConnector {

    /**
     * Connects to the exchange and starts streaming market events.
     *
     * @return A Flux of market events from the exchange
     */
    Flux<MarketEvent> connect();

    /**
     * Disconnects from the exchange and cleans up resources.
     */
    void disconnect();

    /**
     * Returns the exchange name.
     *
     * @return Exchange identifier (e.g., "BINANCE")
     */
    String getExchangeName();

    /**
     * Returns true if the connector is currently connected.
     *
     * @return Connection status
     */
    boolean isConnected();
}
