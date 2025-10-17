package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.Map;

@Serdeable
public record RiskAlert(
    Instant timestamp,
    String ruleId,
    String ruleName,
    Severity severity,
    String symbol,
    String message,
    Map<String, Object> context
) {
    @Serdeable
    public enum Severity {
        LOW, MEDIUM, HIGH, CRITICAL
    }
}
