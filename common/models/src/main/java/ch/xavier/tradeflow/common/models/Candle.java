package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents an aggregated candle/OHLCV bar.
 * Created by aggregating Quote events over specific time intervals (1m, 5m, 1h).
 */
@Serdeable
public record Candle(
        @NotNull Instant timestamp,
        @NotNull String exchange,
        @NotNull String symbol,
        @NotNull String interval,
        @NotNull Instant startTime,
        @NotNull Instant endTime,
        @NotNull @Positive BigDecimal open,
        @NotNull @Positive BigDecimal high,
        @NotNull @Positive BigDecimal low,
        @NotNull @Positive BigDecimal close,
        @NotNull @Positive BigDecimal volume,
        @NotNull @Positive BigDecimal quoteVolume,
        @NotNull Integer numberOfTrades,
        @NotNull @Positive BigDecimal takerBuyBaseVolume,
        @NotNull @Positive BigDecimal takerBuyQuoteVolume
) {}
