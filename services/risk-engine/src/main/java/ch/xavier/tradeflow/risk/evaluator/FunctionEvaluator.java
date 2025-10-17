package ch.xavier.tradeflow.risk.evaluator;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.risk.state.SlidingWindowManager;
import jakarta.inject.Singleton;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.List;

@Singleton
public class FunctionEvaluator {

    private final SlidingWindowManager windowManager;

    public FunctionEvaluator(SlidingWindowManager windowManager) {
        this.windowManager = windowManager;
    }

    public BigDecimal evaluateAverage(String field, String window, EnrichedTrade currentTrade) {
        String symbol = currentTrade.originalTrade().symbol();
        Duration duration = parseDuration(window);

        List<EnrichedTrade> windowTrades = windowManager.getWindow(symbol, duration);

        if (windowTrades.isEmpty()) {
            return BigDecimal.ZERO;
        }

        BigDecimal sum = BigDecimal.ZERO;
        for (EnrichedTrade trade : windowTrades) {
            Object fieldValue = FieldAccessor.getField(trade, field);
            if (fieldValue instanceof BigDecimal bd) {
                sum = sum.add(bd);
            } else if (fieldValue instanceof Number num) {
                sum = sum.add(new BigDecimal(num.toString()));
            }
        }

        return sum.divide(BigDecimal.valueOf(windowTrades.size()), 8, RoundingMode.HALF_UP);
    }

    private Duration parseDuration(String window) {
        return switch (window) {
            case "1m" -> Duration.ofMinutes(1);
            case "5m" -> Duration.ofMinutes(5);
            case "15m" -> Duration.ofMinutes(15);
            case "1h" -> Duration.ofHours(1);
            default -> throw new IllegalArgumentException("Invalid window: " + window);
        };
    }
}
