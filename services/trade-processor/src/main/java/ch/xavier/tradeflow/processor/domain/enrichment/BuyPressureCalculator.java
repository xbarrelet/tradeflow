package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.Trade;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Calculates buy/sell pressure ratio from order flow analysis.
 * Maintains rolling window of trades to calculate buy volume / total volume ratio.
 */
@Singleton
public class BuyPressureCalculator {

    private static final Logger LOG = LoggerFactory.getLogger(BuyPressureCalculator.class);
    private static final int WINDOW_SECONDS = 60; // 1-minute window

    // Symbol -> {timestamp -> (buyVolume, totalVolume)}
    private final Map<String, Map<Long, VolumePair>> symbolWindow = new ConcurrentHashMap<>();

    private record VolumePair(BigDecimal buyVolume, BigDecimal totalVolume) {}

    /**
     * Calculates buy pressure ratio for a trade.
     * Ratio = Buy Volume / Total Volume over the last minute.
     *
     * @param trade The trade to analyze
     * @return Buy pressure ratio (0.0 to 1.0), where >0.5 indicates buying pressure
     */
    public BigDecimal calculate(Trade trade) {
        String symbol = trade.symbol();
        long currentSecond = trade.eventTime().getEpochSecond();

        // Get or create window for symbol
        Map<Long, VolumePair> window = symbolWindow.computeIfAbsent(symbol, k -> new ConcurrentHashMap<>());

        // Clean old entries (older than 1 minute)
        long cutoffTime = currentSecond - WINDOW_SECONDS;
        window.entrySet().removeIf(entry -> entry.getKey() < cutoffTime);

        // Update current second with this trade
        window.compute(currentSecond, (k, existing) -> {
            BigDecimal buyVol = trade.isLongTrade() ? trade.quantity() : BigDecimal.ZERO;
            BigDecimal totalVol = trade.quantity();

            if (existing != null) {
                buyVol = existing.buyVolume.add(buyVol);
                totalVol = existing.totalVolume.add(totalVol);
            }

            return new VolumePair(buyVol, totalVol);
        });

        // Calculate total buy and total volume across window
        BigDecimal totalBuyVolume = BigDecimal.ZERO;
        BigDecimal totalVolume = BigDecimal.ZERO;

        for (VolumePair pair : window.values()) {
            totalBuyVolume = totalBuyVolume.add(pair.buyVolume);
            totalVolume = totalVolume.add(pair.totalVolume);
        }

        // Calculate ratio
        if (totalVolume.compareTo(BigDecimal.ZERO) == 0) {
            return BigDecimal.valueOf(0.5); // Neutral if no volume
        }

        return totalBuyVolume.divide(totalVolume, 4, RoundingMode.HALF_UP);
    }
}
