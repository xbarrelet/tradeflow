package ch.xavier.tradeflow.gateway.binance.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;

/**
 * Binance book ticker event (best bid/ask) from WebSocket stream.
 * Stream name: <symbol>@bookTicker
 */
@Serdeable
public record BinanceBookTickerEvent(
    @JsonProperty("e") String eventType,
    @JsonProperty("E") Long eventTime,
    @JsonProperty("s") String symbol,
    @JsonProperty("u") Long updateId,
    @JsonProperty("b") BigDecimal bestBidPrice,
    @JsonProperty("B") BigDecimal bestBidQty,
    @JsonProperty("a") BigDecimal bestAskPrice,
    @JsonProperty("A") BigDecimal bestAskQty
) implements BinanceEvent {

    @Override
    public String getEventType() {
        return eventType;
    }

    @Override
    public Long getEventTime() {
        return eventTime;
    }

    @Override
    public String getSymbol() {
        return symbol;
    }
}
