package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record VwapData(
        Instant timestamp,
        String symbol,
        String exchange,
        BigDecimal vwap,
        BigDecimal price,
        String volumeBucket,
        BigDecimal anomalyScore
) {}
