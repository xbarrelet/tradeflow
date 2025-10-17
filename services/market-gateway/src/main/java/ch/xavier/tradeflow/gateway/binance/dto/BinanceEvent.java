package ch.xavier.tradeflow.gateway.binance.dto;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Base interface for all Binance WebSocket events.
 */
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "e"
)
@JsonSubTypes({
    @JsonSubTypes.Type(value = BinanceAggTradeEvent.class, name = "aggTrade"),
    @JsonSubTypes.Type(value = BinanceBookTickerEvent.class, name = "bookTicker"),
    @JsonSubTypes.Type(value = BinanceKlineEvent.class, name = "kline"),
    @JsonSubTypes.Type(value = Binance24hrTickerEvent.class, name = "24hrTicker")
})
public sealed interface BinanceEvent
        permits BinanceAggTradeEvent, BinanceBookTickerEvent, BinanceKlineEvent, Binance24hrTickerEvent {

    String getEventType();
    Long getEventTime();
    String getSymbol();
}
