package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a kline/candlestick event from an exchange (Binance kline).
 */
@Serdeable
public record Quote(
        @NotNull Instant eventTime,
        @NotNull String exchange,
        @NotNull String symbol,
        @NotNull Instant startTime,
        @NotNull Instant closeTime,
        @NotNull String interval,
        @NotNull @Positive BigDecimal openPrice,
        @NotNull @Positive BigDecimal closePrice,
        @NotNull @Positive BigDecimal highPrice,
        @NotNull @Positive BigDecimal lowPrice,
        @NotNull @Positive BigDecimal baseVolume,
        @NotNull @Positive BigDecimal quoteVolume,
        @NotNull Integer numberOfTrades,
        @NotNull Boolean isClosed,
        @NotNull @Positive BigDecimal takerBuyBaseVolume,
        @NotNull @Positive BigDecimal takerBuyQuoteVolume
) implements MarketEvent {}
