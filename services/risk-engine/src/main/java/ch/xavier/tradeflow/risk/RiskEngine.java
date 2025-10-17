package ch.xavier.tradeflow.risk;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.risk.alert.AlertGenerator;
import ch.xavier.tradeflow.risk.domain.EvaluationContext;
import ch.xavier.tradeflow.risk.domain.ParsedRule;
import ch.xavier.tradeflow.risk.dsl.RuleLoader;
import ch.xavier.tradeflow.risk.evaluator.FunctionEvaluator;
import ch.xavier.tradeflow.risk.health.RiskEngineHealthIndicator;
import ch.xavier.tradeflow.risk.kafka.EnrichedTradeConsumer;
import ch.xavier.tradeflow.risk.metrics.RiskEngineMetrics;
import ch.xavier.tradeflow.risk.state.SlidingWindowManager;
import io.micronaut.context.annotation.Value;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.runtime.event.annotation.EventListener;
import jakarta.annotation.PostConstruct;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

@Singleton
public class RiskEngine {
    private static final Logger LOG = LoggerFactory.getLogger(RiskEngine.class);

    private final RuleLoader ruleLoader;
    private final EnrichedTradeConsumer consumer;
    private final AlertGenerator alertGenerator;
    private final SlidingWindowManager windowManager;
    private final FunctionEvaluator functionEvaluator;
    private final RiskEngineMetrics metrics;
    private final RiskEngineHealthIndicator healthIndicator;

    @Value("${risk.rules.directory:rules/}")
    private String rulesDirectory;

    private List<ParsedRule> rules;

    public RiskEngine(
            RuleLoader ruleLoader,
            EnrichedTradeConsumer consumer,
            AlertGenerator alertGenerator,
            SlidingWindowManager windowManager,
            FunctionEvaluator functionEvaluator,
            RiskEngineMetrics metrics,
            RiskEngineHealthIndicator healthIndicator) {
        this.ruleLoader = ruleLoader;
        this.consumer = consumer;
        this.alertGenerator = alertGenerator;
        this.windowManager = windowManager;
        this.functionEvaluator = functionEvaluator;
        this.metrics = metrics;
        this.healthIndicator = healthIndicator;
    }

    @PostConstruct
    public void init() {
        rules = ruleLoader.loadRules(rulesDirectory);
        LOG.info("Loaded {} rules from {}", rules.size(), rulesDirectory);
        rules.forEach(rule -> LOG.info("  - Rule: '{}'", rule.name()));
        healthIndicator.markReady();
    }

    @EventListener
    public void onApplicationStarted(StartupEvent event) {
        consumer.consume()
            .doOnNext(this::processTrade)
            .doOnError(e -> LOG.error("Error in trade processing stream", e))
            .subscribe();

        LOG.info("Risk Engine started, consuming enriched-trades topic");
    }

    private void processTrade(EnrichedTrade trade) {
        try {
            windowManager.addTrade(trade);

            EvaluationContext context = new EvaluationContext(windowManager, functionEvaluator);

            for (ParsedRule rule : rules) {
                long startTime = System.nanoTime();

                boolean matched = rule.condition().evaluate(trade, context);

                metrics.recordEvaluation(rule.name(), System.nanoTime() - startTime);

                if (matched) {
                    LOG.debug("Rule '{}' matched for {} at price {}",
                        rule.name(),
                        trade.originalTrade().symbol(),
                        trade.originalTrade().price());
                    alertGenerator.generateAlert(rule, trade);
                    metrics.incrementAlerts(rule.name());
                }
            }

            metrics.incrementTradesProcessed();
            healthIndicator.markProcessed();

        } catch (Exception e) {
            LOG.error("Error processing trade for symbol {}",
                trade.originalTrade().symbol(), e);
            metrics.incrementErrors();
        }
    }
}
