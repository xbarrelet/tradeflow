package ch.xavier.tradeflow.aggregation.aggregator;

import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Mutable accumulator for building candles within Kafka Streams windows.
 * Holds intermediate state during OHLCV aggregation.
 */
@Serdeable
public record CandleAccumulator(
        Instant timestamp,
        String exchange,
        String symbol,
        String interval,
        Instant startTime,
        Instant endTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        BigDecimal volume,
        BigDecimal quoteVolume,
        Integer numberOfTrades,
        BigDecimal takerBuyBaseVolume,
        BigDecimal takerBuyQuoteVolume
) {}
