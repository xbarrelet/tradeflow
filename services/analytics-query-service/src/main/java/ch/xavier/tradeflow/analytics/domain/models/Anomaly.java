package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record Anomaly(
        Instant timestamp,
        String symbol,
        String exchange,
        BigDecimal price,
        BigDecimal quantity,
        String volumeBucket,
        BigDecimal zScore,
        BigDecimal priceMomentum,
        BigDecimal volatilityScore
) {}
