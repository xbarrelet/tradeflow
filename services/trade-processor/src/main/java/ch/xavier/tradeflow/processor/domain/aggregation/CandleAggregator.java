package ch.xavier.tradeflow.processor.domain.aggregation;

import ch.xavier.tradeflow.common.models.Candle;
import ch.xavier.tradeflow.common.models.Quote;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Aggregates Quote events into Candle bars for different time intervals.
 * Supports 1m, 5m, and 1h candle generation.
 */
@Singleton
public class CandleAggregator {

    private static final Logger LOG = LoggerFactory.getLogger(CandleAggregator.class);

    /**
     * Aggregates quotes into 1-minute candles.
     */
    public Flux<Candle> aggregate1mCandles(Flux<Quote> quotes) {
        return aggregateCandles(quotes, Duration.ofMinutes(1), "1m");
    }

    /**
     * Aggregates quotes into 5-minute candles.
     */
    public Flux<Candle> aggregate5mCandles(Flux<Quote> quotes) {
        return aggregateCandles(quotes, Duration.ofMinutes(5), "5m");
    }

    /**
     * Aggregates quotes into 1-hour candles.
     */
    public Flux<Candle> aggregate1hCandles(Flux<Quote> quotes) {
        return aggregateCandles(quotes, Duration.ofHours(1), "1h");
    }

    /**
     * Generic method to aggregate quotes into candles for a specific time window.
     * Groups quotes by symbol and time window, then combines them into a single candle.
     */
    private Flux<Candle> aggregateCandles(Flux<Quote> quotes, Duration windowDuration, String interval) {
        return quotes
                // Only process closed quotes
                .filter(Quote::isClosed)
                // Group by symbol to maintain separate windows per symbol
                .groupBy(Quote::symbol)
                .flatMap(symbolGroup ->
                    symbolGroup
                        // Window quotes by time
                        .window(windowDuration)
                        .flatMap(window -> window
                            .collectList()
                            .flatMap(quoteList -> aggregateQuotesToCandle(quoteList, interval))
                        )
                )
                .doOnNext(candle -> LOG.debug("Aggregated {} candle for {}: open={}, close={}, volume={}",
                        interval, candle.symbol(), candle.open(), candle.close(), candle.volume()));
    }

    /**
     * Combines multiple Quote events into a single Candle.
     * Uses the first quote's open, calculates high/low/close from all quotes,
     * and sums volumes and trade counts.
     */
    private Mono<Candle> aggregateQuotesToCandle(List<Quote> quotes, String interval) {
        if (quotes.isEmpty()) {
            return Mono.empty();
        }

        // Sort quotes by time to ensure proper OHLC calculation
        quotes.sort((q1, q2) -> q1.startTime().compareTo(q2.startTime()));

        Quote firstQuote = quotes.get(0);
        Quote lastQuote = quotes.get(quotes.size() - 1);

        // Calculate OHLC values
        BigDecimal open = firstQuote.openPrice();
        BigDecimal close = lastQuote.closePrice();
        BigDecimal high = quotes.stream()
                .map(Quote::highPrice)
                .max(BigDecimal::compareTo)
                .orElse(BigDecimal.ZERO);
        BigDecimal low = quotes.stream()
                .map(Quote::lowPrice)
                .min(BigDecimal::compareTo)
                .orElse(BigDecimal.ZERO);

        // Sum volumes and trade counts
        BigDecimal totalVolume = quotes.stream()
                .map(Quote::baseVolume)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal totalQuoteVolume = quotes.stream()
                .map(Quote::quoteVolume)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal totalTakerBuyBaseVolume = quotes.stream()
                .map(Quote::takerBuyBaseVolume)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal totalTakerBuyQuoteVolume = quotes.stream()
                .map(Quote::takerBuyQuoteVolume)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        int totalTrades = quotes.stream()
                .mapToInt(Quote::numberOfTrades)
                .sum();

        Candle candle = new Candle(
                Instant.now(),
                firstQuote.exchange(),
                firstQuote.symbol(),
                interval,
                firstQuote.startTime(),
                lastQuote.closeTime(),
                open,
                high,
                low,
                close,
                totalVolume,
                totalQuoteVolume,
                totalTrades,
                totalTakerBuyBaseVolume,
                totalTakerBuyQuoteVolume
        );

        return Mono.just(candle);
    }
}
