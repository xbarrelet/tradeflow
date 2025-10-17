package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record HistoricalVwap(
        Instant timestamp,
        String symbol,
        String exchange,
        BigDecimal vwap,
        BigDecimal volume,
        Long tradeCount,
        BigDecimal lowPrice,
        BigDecimal highPrice,
        BigDecimal priceRangePercent
) {}
