package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record ArbitrageOpportunity(
        Instant timestamp,
        String symbol,
        String exchangeBuy,
        String exchangeSell,
        BigDecimal priceBuy,
        BigDecimal priceSell,
        BigDecimal spreadPercent,
        BigDecimal potentialProfit
) {}
