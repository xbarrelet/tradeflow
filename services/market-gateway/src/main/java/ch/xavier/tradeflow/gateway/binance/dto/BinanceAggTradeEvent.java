package ch.xavier.tradeflow.gateway.binance.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;

/**
 * Binance aggregate trade event from WebSocket stream.
 * Stream name: <symbol>@aggTrade
 */
@Serdeable
public record BinanceAggTradeEvent(
    @JsonProperty("e") String eventType,
    @JsonProperty("E") Long eventTime,
    @JsonProperty("s") String symbol,
    @JsonProperty("a") Long aggregateTradeId,
    @JsonProperty("p") BigDecimal price,
    @JsonProperty("q") BigDecimal quantity,
    @JsonProperty("f") Long firstTradeId,
    @JsonProperty("l") Long lastTradeId,
    @JsonProperty("T") Long tradeTime,
    @JsonProperty("m") Boolean isBuyerMaker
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
