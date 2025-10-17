package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;

public sealed interface Condition
    permits AndCondition, OrCondition, NotCondition, ComparisonCondition, InCondition, FunctionCondition {

    boolean evaluate(EnrichedTrade trade, EvaluationContext context);
}
