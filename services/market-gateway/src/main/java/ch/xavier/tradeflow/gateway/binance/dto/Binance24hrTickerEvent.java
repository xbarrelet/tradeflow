package ch.xavier.tradeflow.gateway.binance.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;

/**
 * Binance 24hr ticker statistics event from WebSocket stream.
 * Stream name: <symbol>@ticker
 */
@Serdeable
public record Binance24hrTickerEvent(
    @JsonProperty("e") String eventType,
    @JsonProperty("E") Long eventTime,
    @JsonProperty("s") String symbol,
    @JsonProperty("p") BigDecimal priceChange,
    @JsonProperty("P") BigDecimal priceChangePercent,
    @JsonProperty("w") BigDecimal weightedAvgPrice,
    @JsonProperty("x") BigDecimal firstTradePrice,
    @JsonProperty("c") BigDecimal lastPrice,
    @JsonProperty("Q") BigDecimal lastQuantity,
    @JsonProperty("b") BigDecimal bestBidPrice,
    @JsonProperty("B") BigDecimal bestBidQty,
    @JsonProperty("a") BigDecimal bestAskPrice,
    @JsonProperty("A") BigDecimal bestAskQty,
    @JsonProperty("o") BigDecimal openPrice,
    @JsonProperty("h") BigDecimal highPrice,
    @JsonProperty("l") BigDecimal lowPrice,
    @JsonProperty("v") BigDecimal totalTradedBaseAssetVolume,
    @JsonProperty("q") BigDecimal totalTradedQuoteAssetVolume,
    @JsonProperty("O") Long statisticsOpenTime,
    @JsonProperty("C") Long statisticsCloseTime,
    @JsonProperty("F") Long firstTradeId,
    @JsonProperty("L") Long lastTradeId,
    @JsonProperty("n") Integer totalNumberOfTrades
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
