package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.Trade;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Calculates real-time volatility score using rolling standard deviation.
 */
@Singleton
public class VolatilityCalculator {

    private static final Logger LOG = LoggerFactory.getLogger(VolatilityCalculator.class);
    private static final int MAX_WINDOW_SIZE = 20; // Last 20 trades

    // Symbol -> List of recent prices
    private final Map<String, List<BigDecimal>> symbolPrices = new ConcurrentHashMap<>();

    /**
     * Calculates volatility score for a trade based on recent price standard deviation.
     *
     * @param trade The trade to analyze
     * @return Volatility score (standard deviation of recent prices as percentage)
     */
    public BigDecimal calculate(Trade trade) {
        String symbol = trade.symbol();

        // Get or create price window for symbol
        List<BigDecimal> prices = symbolPrices.computeIfAbsent(symbol, k -> new ArrayList<>());

        // Add current price
        prices.add(trade.price());

        // Keep only last MAX_WINDOW_SIZE prices
        if (prices.size() > MAX_WINDOW_SIZE) {
            prices.remove(0);
        }

        // Calculate standard deviation if we have enough data
        if (prices.size() < 2) {
            return BigDecimal.ZERO;
        }

        // Calculate mean
        BigDecimal sum = BigDecimal.ZERO;
        for (BigDecimal price : prices) {
            sum = sum.add(price);
        }
        BigDecimal mean = sum.divide(BigDecimal.valueOf(prices.size()), 8, RoundingMode.HALF_UP);

        // Calculate variance
        BigDecimal variance = BigDecimal.ZERO;
        for (BigDecimal price : prices) {
            BigDecimal diff = price.subtract(mean);
            variance = variance.add(diff.multiply(diff));
        }
        variance = variance.divide(BigDecimal.valueOf(prices.size()), 8, RoundingMode.HALF_UP);

        // Calculate standard deviation (approximation using Newton's method)
        BigDecimal stdDev = sqrt(variance);

        // Return as percentage of mean price
        if (mean.compareTo(BigDecimal.ZERO) > 0) {
            return stdDev.divide(mean, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));
        }

        return BigDecimal.ZERO;
    }

    /**
     * Square root approximation using Newton's method.
     */
    private BigDecimal sqrt(BigDecimal value) {
        if (value.compareTo(BigDecimal.ZERO) <= 0) {
            return BigDecimal.ZERO;
        }

        BigDecimal x = value;
        BigDecimal last;
        BigDecimal two = BigDecimal.valueOf(2);

        do {
            last = x;
            x = value.divide(x, 8, RoundingMode.HALF_UP);
            x = x.add(last);
            x = x.divide(two, 8, RoundingMode.HALF_UP);
        } while (x.subtract(last).abs().compareTo(new BigDecimal("0.00000001")) > 0);

        return x;
    }
}
