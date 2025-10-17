package ch.xavier.tradeflow.aggregation.models;

import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a cross-exchange arbitrage opportunity.
 * Placeholder for future multi-exchange support.
 */
@Serdeable
public record ArbitrageAlert(
        Instant timestamp,
        String symbol,
        String exchangeBuy,
        String exchangeSell,
        BigDecimal priceBuy,
        BigDecimal priceSell,
        BigDecimal spreadPercent,
        BigDecimal potentialProfit
) {}
