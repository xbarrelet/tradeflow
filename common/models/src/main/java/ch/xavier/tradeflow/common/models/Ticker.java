package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a 24-hour ticker summary from an exchange (Binance 24hrTicker).
 */
@Serdeable
public record Ticker(
        @NotNull Instant eventTime,
        @NotNull String exchange,
        @NotNull String symbol,
        @NotNull BigDecimal priceChange,
        @NotNull BigDecimal priceChangePercent,
        @NotNull @Positive BigDecimal lastPrice,
        @NotNull @Positive BigDecimal openPrice,
        @NotNull @Positive BigDecimal highPrice,
        @NotNull @Positive BigDecimal lowPrice,
        @NotNull @Positive BigDecimal baseVolume,
        @NotNull @Positive BigDecimal quoteVolume,
        @NotNull Long numberOfTrades
) implements MarketEvent {}