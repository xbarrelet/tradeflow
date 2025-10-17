package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderFlow(
        Instant period,
        String symbol,
        String exchange,
        BigDecimal avgBuyPressure,
        Long tradeCount,
        String flowType
) {}
