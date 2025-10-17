package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.risk.evaluator.FieldAccessor;

import java.util.List;

public record InCondition(String field, List<String> values) implements Condition {
    @Override
    public boolean evaluate(EnrichedTrade trade, EvaluationContext context) {
        Object fieldValue = FieldAccessor.getField(trade, field);
        String stringValue = fieldValue.toString();
        return values.contains(stringValue);
    }
}
