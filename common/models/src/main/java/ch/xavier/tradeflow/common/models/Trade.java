package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents an aggregate trade event from an exchange (Binance aggTrade).
 */
@Serdeable
public record Trade(
        @NotNull Instant eventTime,
        @NotNull String exchange,
        @NotNull String symbol,
        @NotNull Long aggregateTradeId,
        @NotNull @Positive BigDecimal price,
        @NotNull @Positive BigDecimal quantity,
        @NotNull Instant tradeTime,
        @NotNull Boolean isLongTrade
) implements MarketEvent {}
