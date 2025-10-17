package ch.xavier.tradeflow.gateway.binance.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;

/**
 * Binance kline/candlestick event from WebSocket stream.
 * Stream name: <symbol>@kline_<interval>
 */
@Serdeable
public record BinanceKlineEvent(
    @JsonProperty("e") String eventType,
    @JsonProperty("E") Long eventTime,
    @JsonProperty("s") String symbol,
    @JsonProperty("k") KlineData kline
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

    @Serdeable
    public record KlineData(
        @JsonProperty("t") Long startTime,
        @JsonProperty("T") Long closeTime,
        @JsonProperty("s") String symbol,
        @JsonProperty("i") String interval,
        @JsonProperty("f") Long firstTradeId,
        @JsonProperty("L") Long lastTradeId,
        @JsonProperty("o") BigDecimal openPrice,
        @JsonProperty("c") BigDecimal closePrice,
        @JsonProperty("h") BigDecimal highPrice,
        @JsonProperty("l") BigDecimal lowPrice,
        @JsonProperty("v") BigDecimal baseAssetVolume,
        @JsonProperty("n") Integer numberOfTrades,
        @JsonProperty("x") Boolean isClosed,
        @JsonProperty("q") BigDecimal quoteAssetVolume,
        @JsonProperty("V") BigDecimal takerBuyBaseAssetVolume,
        @JsonProperty("Q") BigDecimal takerBuyQuoteAssetVolume
    ) {}
}
