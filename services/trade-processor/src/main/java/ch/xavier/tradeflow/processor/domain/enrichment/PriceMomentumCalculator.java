package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.Trade;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Calculates short-term price momentum indicator.
 * Momentum = (Current Price - Price N seconds ago) / Price N seconds ago * 100
 */
@Singleton
public class PriceMomentumCalculator {

    private static final Logger LOG = LoggerFactory.getLogger(PriceMomentumCalculator.class);
    private static final int LOOKBACK_SECONDS = 30; // 30-second momentum

    // Symbol -> TreeMap<timestamp, price>
    private final Map<String, TreeMap<Long, BigDecimal>> symbolPriceHistory = new ConcurrentHashMap<>();

    /**
     * Calculates price momentum for a trade.
     *
     * @param trade The trade to analyze
     * @return Momentum percentage (-100 to +100), positive indicates upward momentum
     */
    public BigDecimal calculate(Trade trade) {
        String symbol = trade.symbol();
        long currentMillis = trade.eventTime().toEpochMilli();

        // Get or create price history for symbol
        TreeMap<Long, BigDecimal> priceHistory = symbolPriceHistory.computeIfAbsent(
            symbol,
            k -> new TreeMap<>()
        );

        // Clean old entries (older than lookback period)
        long cutoffTime = currentMillis - (LOOKBACK_SECONDS * 1000L);
        priceHistory.headMap(cutoffTime).clear();

        // Get price from lookback period
        Map.Entry<Long, BigDecimal> oldestEntry = priceHistory.firstEntry();

        // Add current price
        priceHistory.put(currentMillis, trade.price());

        // Calculate momentum if we have historical data
        if (oldestEntry != null && oldestEntry.getValue() != null) {
            BigDecimal oldPrice = oldestEntry.getValue();
            BigDecimal currentPrice = trade.price();

            if (oldPrice.compareTo(BigDecimal.ZERO) > 0) {
                return currentPrice.subtract(oldPrice)
                        .divide(oldPrice, 4, RoundingMode.HALF_UP)
                        .multiply(BigDecimal.valueOf(100));
            }
        }

        return BigDecimal.ZERO; // No momentum if insufficient data
    }
}
