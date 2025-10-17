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
 * Detects statistical anomalies in trade prices using Z-score.
 * Z-score = (value - mean) / stddev
 * Values with |Z-score| > 2 are considered anomalous (2 standard deviations from mean)
 */
@Singleton
public class AnomalyDetector {

    private static final Logger LOG = LoggerFactory.getLogger(AnomalyDetector.class);
    private static final int WINDOW_SIZE = 50; // Last 50 trades for baseline

    // Symbol -> List of recent prices
    private final Map<String, List<BigDecimal>> symbolBaseline = new ConcurrentHashMap<>();

    /**
     * Calculates anomaly score (Z-score) for a trade.
     *
     * @param trade The trade to analyze
     * @return Z-score (positive = above average, negative = below average)
     */
    public BigDecimal calculate(Trade trade) {
        String symbol = trade.symbol();

        // Get or create baseline for symbol
        List<BigDecimal> baseline = symbolBaseline.computeIfAbsent(symbol, k -> new ArrayList<>());

        // Need sufficient data to calculate anomaly
        if (baseline.size() < 10) {
            baseline.add(trade.price());
            return BigDecimal.ZERO;
        }

        // Calculate mean and standard deviation of baseline
        BigDecimal sum = BigDecimal.ZERO;
        for (BigDecimal price : baseline) {
            sum = sum.add(price);
        }
        BigDecimal mean = sum.divide(BigDecimal.valueOf(baseline.size()), 8, RoundingMode.HALF_UP);

        BigDecimal variance = BigDecimal.ZERO;
        for (BigDecimal price : baseline) {
            BigDecimal diff = price.subtract(mean);
            variance = variance.add(diff.multiply(diff));
        }
        variance = variance.divide(BigDecimal.valueOf(baseline.size()), 8, RoundingMode.HALF_UP);
        BigDecimal stdDev = sqrt(variance);

        // Calculate Z-score for current price
        BigDecimal zScore = BigDecimal.ZERO;
        if (stdDev.compareTo(BigDecimal.ZERO) > 0) {
            zScore = trade.price().subtract(mean)
                    .divide(stdDev, 4, RoundingMode.HALF_UP);
        }

        // Add current price to baseline
        baseline.add(trade.price());

        // Keep only last WINDOW_SIZE prices
        if (baseline.size() > WINDOW_SIZE) {
            baseline.remove(0);
        }

        if (zScore.abs().compareTo(BigDecimal.valueOf(2)) > 0) {
            LOG.debug("Anomaly detected for {}: Z-score={}, price={}, mean={}",
                    symbol, zScore, trade.price(), mean);
        }

        return zScore;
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
