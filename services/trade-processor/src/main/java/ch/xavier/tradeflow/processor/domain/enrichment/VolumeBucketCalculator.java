package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.Trade;
import jakarta.inject.Singleton;

import java.math.BigDecimal;

/**
 * Classifies trades into volume buckets for whale detection.
 * Buckets: tiny (<$1k), small ($1k-$10k), medium ($10k-$100k), large ($100k-$1M), whale (>$1M)
 */
@Singleton
public class VolumeBucketCalculator {

    private static final BigDecimal TINY_THRESHOLD = new BigDecimal("1000");
    private static final BigDecimal SMALL_THRESHOLD = new BigDecimal("10000");
    private static final BigDecimal MEDIUM_THRESHOLD = new BigDecimal("100000");
    private static final BigDecimal LARGE_THRESHOLD = new BigDecimal("1000000");

    /**
     * Calculates the volume bucket for a trade based on notional value.
     *
     * @param trade The trade to classify
     * @return The volume bucket: 'tiny', 'small', 'medium', 'large', or 'whale'
     */
    public String calculate(Trade trade) {
        BigDecimal notionalValue = trade.price().multiply(trade.quantity());

        if (notionalValue.compareTo(TINY_THRESHOLD) < 0) {
            return "tiny";
        } else if (notionalValue.compareTo(SMALL_THRESHOLD) < 0) {
            return "small";
        } else if (notionalValue.compareTo(MEDIUM_THRESHOLD) < 0) {
            return "medium";
        } else if (notionalValue.compareTo(LARGE_THRESHOLD) < 0) {
            return "large";
        } else {
            return "whale";
        }
    }
}
