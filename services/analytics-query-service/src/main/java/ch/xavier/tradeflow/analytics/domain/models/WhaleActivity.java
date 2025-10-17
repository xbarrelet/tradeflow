package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record WhaleActivity(
        Instant hour,
        String symbol,
        String exchange,
        Long largeTradeCount,
        BigDecimal largeVolumeUsd,
        BigDecimal totalVolumeUsd,
        BigDecimal whalePercent
) {}
