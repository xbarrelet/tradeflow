package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;

public record NotCondition(Condition condition) implements Condition {
    @Override
    public boolean evaluate(EnrichedTrade trade, EvaluationContext context) {
        return !condition.evaluate(trade, context);
    }
}
