package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a book ticker update from an exchange (Binance bookTicker - best bid/ask only).
 */
@Serdeable
public record OrderBookUpdate(
        @NotNull Instant eventTime,
        @NotNull String exchange,
        @NotNull String symbol,
        @NotNull Long updateId,
        @NotNull Instant transactionTime,
        @NotNull @Positive BigDecimal bestBidPrice,
        @NotNull @Positive BigDecimal bestBidQty,
        @NotNull @Positive BigDecimal bestAskPrice,
        @NotNull @Positive BigDecimal bestAskQty
) implements MarketEvent {}
