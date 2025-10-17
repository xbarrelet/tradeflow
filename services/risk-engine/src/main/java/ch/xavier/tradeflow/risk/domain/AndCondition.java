package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;

public record AndCondition(Condition left, Condition right) implements Condition {
    @Override
    public boolean evaluate(EnrichedTrade trade, EvaluationContext context) {
        return left.evaluate(trade, context) && right.evaluate(trade, context);
    }
}
