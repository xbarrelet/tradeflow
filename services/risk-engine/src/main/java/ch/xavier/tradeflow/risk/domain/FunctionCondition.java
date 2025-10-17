package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.risk.evaluator.FunctionEvaluator;
import ch.xavier.tradeflow.risk.evaluator.OperatorEvaluator;

import java.math.BigDecimal;

public record FunctionCondition(String functionName, String field, String timeWindow, String operator, String value) implements Condition {
    @Override
    public boolean evaluate(EnrichedTrade trade, EvaluationContext context) {
        FunctionEvaluator functionEvaluator = context.getFunctionEvaluator();

        BigDecimal functionResult = switch (functionName) {
            case "average" -> functionEvaluator.evaluateAverage(field, timeWindow, trade);
            default -> throw new IllegalArgumentException("Unknown function: " + functionName);
        };

        return OperatorEvaluator.compare(functionResult, operator, value);
    }
}
