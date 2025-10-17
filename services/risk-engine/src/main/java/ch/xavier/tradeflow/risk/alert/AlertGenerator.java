package ch.xavier.tradeflow.risk.alert;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.common.models.RiskAlert;
import ch.xavier.tradeflow.risk.domain.ParsedRule;
import ch.xavier.tradeflow.risk.kafka.RiskAlertProducer;
import ch.xavier.tradeflow.risk.state.AlertDeduplicator;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Singleton
public class AlertGenerator {
    private static final Logger LOG = LoggerFactory.getLogger(AlertGenerator.class);

    private final RiskAlertProducer kafkaProducer;
    private final AlertDeduplicator deduplicator;

    public AlertGenerator(RiskAlertProducer kafkaProducer, AlertDeduplicator deduplicator) {
        this.kafkaProducer = kafkaProducer;
        this.deduplicator = deduplicator;
    }

    public void generateAlert(ParsedRule rule, EnrichedTrade trade) {
        if (deduplicator.isDuplicate(rule.name(), trade.originalTrade().symbol())) {
            LOG.debug("Skipping duplicate alert for rule '{}' on symbol '{}'",
                rule.name(), trade.originalTrade().symbol());
            return;
        }

        RiskAlert.Severity severity = mapSeverity(rule.action().severity());

        RiskAlert alert = new RiskAlert(
            Instant.now(),
            generateRuleId(rule.name()),
            rule.name(),
            severity,
            trade.originalTrade().symbol(),
            rule.action().formatMessage(trade),
            buildContext(trade)
        );

        kafkaProducer.publish(alert)
            .doOnSuccess(a -> {
                LOG.info("Published alert: {} - {} on {}",
                    severity, rule.name(), trade.originalTrade().symbol());
                deduplicator.markPublished(rule.name(), trade.originalTrade().symbol());
            })
            .doOnError(e -> LOG.error("Failed to publish alert for rule '{}'", rule.name(), e))
            .subscribe();
    }

    private String generateRuleId(String ruleName) {
        return ruleName.toLowerCase().replaceAll("[^a-z0-9]+", "-") + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private RiskAlert.Severity mapSeverity(ch.xavier.tradeflow.risk.domain.Severity severity) {
        return switch (severity) {
            case LOW -> RiskAlert.Severity.LOW;
            case MEDIUM -> RiskAlert.Severity.MEDIUM;
            case HIGH -> RiskAlert.Severity.HIGH;
            case CRITICAL -> RiskAlert.Severity.CRITICAL;
        };
    }

    private Map<String, Object> buildContext(EnrichedTrade trade) {
        return Map.of(
            "price", trade.originalTrade().price().toString(),
            "volume", trade.originalTrade().quantity().toString(),
            "spread", trade.spread() != null ? trade.spread().toString() : "N/A",
            "vwap", trade.vwap() != null ? trade.vwap().toString() : "N/A",
            "anomalyScore", trade.anomalyScore() != null ? trade.anomalyScore().toString() : "N/A",
            "exchange", trade.originalTrade().exchange()
        );
    }
}
