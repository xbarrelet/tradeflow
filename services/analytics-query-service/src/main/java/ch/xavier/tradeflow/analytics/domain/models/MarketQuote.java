package ch.xavier.tradeflow.analytics.domain.models;

import java.math.BigDecimal;
import java.time.Instant;

public record MarketQuote(
        String symbol,
        String exchange,
        Instant timestamp,
        BigDecimal bestBidPrice,
        BigDecimal bestAskPrice,
        BigDecimal midPrice,
        BigDecimal spread,
        BigDecimal spreadPercent,
        BigDecimal bestBidQty,
        BigDecimal bestAskQty
) {}
