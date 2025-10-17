package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.risk.evaluator.FieldAccessor;
import ch.xavier.tradeflow.risk.evaluator.OperatorEvaluator;

public record ComparisonCondition(String field, String operator, String value) implements Condition {
    @Override
    public boolean evaluate(EnrichedTrade trade, EvaluationContext context) {
        Object fieldValue = FieldAccessor.getField(trade, field);
        return OperatorEvaluator.compare(fieldValue, operator, value);
    }
}
