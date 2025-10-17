package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;

public record VolatilityRanking(
        String symbol,
        BigDecimal avgVolatility,
        BigDecimal maxVolatility,
        Long sampleCount
) {}
