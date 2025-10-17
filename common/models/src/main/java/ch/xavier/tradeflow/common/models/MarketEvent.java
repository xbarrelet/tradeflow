package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;

/**
 * Base interface for all market events.
 */
@Serdeable
public sealed interface MarketEvent
        permits Trade, Quote, OrderBookUpdate, Ticker {

    Instant eventTime();
    String exchange();
    String symbol();
}
