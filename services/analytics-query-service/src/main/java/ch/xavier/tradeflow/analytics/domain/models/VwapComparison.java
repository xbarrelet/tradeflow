package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;

public record VwapComparison(
        String symbol,
        String exchange,
        BigDecimal avgVwap,
        BigDecimal minVwap,
        BigDecimal maxVwap,
        BigDecimal vwapVolatility,
        Long sampleCount
) {}
