package ch.xavier.tradeflow.aggregation.aggregator;

import ch.xavier.tradeflow.common.models.Candle;
import ch.xavier.tradeflow.common.models.Quote;
import org.apache.kafka.streams.kstream.Aggregator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Aggregator for creating OHLCV candles from Quote events.
 * Uses stateful aggregation within Kafka Streams time windows.
 */
public class CandleAggregator implements Aggregator<String, Quote, CandleAccumulator> {

    private static final Logger LOG = LoggerFactory.getLogger(CandleAggregator.class);

    private final String interval;

    public CandleAggregator(String interval) {
        this.interval = interval;
    }

    @Override
    public CandleAccumulator apply(String key, Quote quote, CandleAccumulator accumulator) {
        if (accumulator == null) {
            // Initialize new candle from first quote in window
            LOG.debug("Initializing new {} candle for {} at {}", interval, quote.symbol(), quote.eventTime());
            return new CandleAccumulator(
                    quote.eventTime(),
                    quote.exchange(),
                    quote.symbol(),
                    interval,
                    quote.startTime(),
                    quote.closeTime(),
                    quote.openPrice(),
                    quote.highPrice(),
                    quote.lowPrice(),
                    quote.closePrice(),
                    quote.baseVolume(),
                    quote.quoteVolume(),
                    quote.numberOfTrades(),
                    quote.takerBuyBaseVolume(),
                    quote.takerBuyQuoteVolume()
            );
        }

        // Update existing candle with new quote
        LOG.trace("Updating {} candle for {} with quote at {}", interval, quote.symbol(), quote.eventTime());

        return new CandleAccumulator(
                accumulator.timestamp(),
                accumulator.exchange(),
                accumulator.symbol(),
                accumulator.interval(),
                accumulator.startTime(),
                quote.closeTime(),  // Update end time to latest quote
                accumulator.open(), // Open stays the same (first quote)
                max(accumulator.high(), quote.highPrice()),
                min(accumulator.low(), quote.lowPrice()),
                quote.closePrice(),  // Close is always the latest price
                accumulator.volume().add(quote.baseVolume()),
                accumulator.quoteVolume().add(quote.quoteVolume()),
                accumulator.numberOfTrades() + quote.numberOfTrades(),
                accumulator.takerBuyBaseVolume().add(quote.takerBuyBaseVolume()),
                accumulator.takerBuyQuoteVolume().add(quote.takerBuyQuoteVolume())
        );
    }

    private BigDecimal max(BigDecimal a, BigDecimal b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    private BigDecimal min(BigDecimal a, BigDecimal b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    /**
     * Converts accumulator to final Candle.
     */
    public static Candle toCandle(CandleAccumulator accumulator) {
        return new Candle(
                accumulator.timestamp(),
                accumulator.exchange(),
                accumulator.symbol(),
                accumulator.interval(),
                accumulator.startTime(),
                accumulator.endTime(),
                accumulator.open(),
                accumulator.high(),
                accumulator.low(),
                accumulator.close(),
                accumulator.volume(),
                accumulator.quoteVolume(),
                accumulator.numberOfTrades(),
                accumulator.takerBuyBaseVolume(),
                accumulator.takerBuyQuoteVolume()
        );
    }
}

