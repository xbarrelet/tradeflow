package ch.xavier.tradeflow.risk.evaluator;

import ch.xavier.tradeflow.common.models.EnrichedTrade;

public class FieldAccessor {

    public static Object getField(EnrichedTrade trade, String fieldName) {
        return switch (fieldName) {
            case "volume" -> trade.originalTrade().quantity();
            case "price" -> trade.originalTrade().price();
            case "spread" -> trade.spread();
            case "volumeBucket" -> trade.volumeBucket();
            case "vwap" -> trade.vwap();
            case "buyPressureRatio" -> trade.buyPressureRatio();
            case "priceMomentum" -> trade.priceMomentum();
            case "volatilityScore" -> trade.volatilityScore();
            case "anomalyScore" -> trade.anomalyScore();
            case "symbol" -> trade.originalTrade().symbol();
            case "exchange" -> trade.originalTrade().exchange();
            default -> throw new IllegalArgumentException("Unknown field: " + fieldName);
        };
    }
}
