package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderbookPressure(
        Instant minute,
        String symbol,
        String exchange,
        BigDecimal avgBidVolume,
        BigDecimal avgAskVolume,
        BigDecimal avgImbalance,
        BigDecimal imbalanceRatio,
        String pressureIndicator
) {}
