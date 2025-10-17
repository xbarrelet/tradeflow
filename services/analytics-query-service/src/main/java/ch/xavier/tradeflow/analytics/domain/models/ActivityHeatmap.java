package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record ActivityHeatmap(
        Instant period,
        String symbol,
        String exchange,
        Long tradeCount,
        BigDecimal totalVolume,
        BigDecimal notionalVolume,
        BigDecimal netFlowRatio,
        String flowType
) {}
