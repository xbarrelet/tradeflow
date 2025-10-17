package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record VolumeBreakdown(
        Instant hour,
        String exchange,
        String symbol,
        BigDecimal totalVolume,
        Long tradeCount,
        BigDecimal marketSharePercent
) {}
