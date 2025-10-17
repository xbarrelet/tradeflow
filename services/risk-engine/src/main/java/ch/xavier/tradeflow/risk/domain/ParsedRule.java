package ch.xavier.tradeflow.risk.domain;

public record ParsedRule(
    String name,
    Condition condition,
    Action action
) {}
