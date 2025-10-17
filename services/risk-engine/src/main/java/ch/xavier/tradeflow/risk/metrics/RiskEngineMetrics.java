package ch.xavier.tradeflow.risk.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.inject.Singleton;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Singleton
public class RiskEngineMetrics {

    private final MeterRegistry meterRegistry;
    private final ConcurrentMap<String, Timer> evaluationTimers = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Counter> alertCounters = new ConcurrentHashMap<>();
    private final Counter errorCounter;
    private final Counter tradesProcessedCounter;

    public RiskEngineMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.errorCounter = Counter.builder("risk_engine.errors")
            .description("Total number of processing errors")
            .register(meterRegistry);
        this.tradesProcessedCounter = Counter.builder("risk_engine.trades_processed")
            .description("Total number of trades processed")
            .register(meterRegistry);
    }

    public void recordEvaluation(String ruleName, long durationNanos) {
        Timer timer = evaluationTimers.computeIfAbsent(ruleName, name ->
            Timer.builder("risk_engine.rule_evaluation")
                .description("Rule evaluation time")
                .tag("rule", name)
                .register(meterRegistry)
        );
        timer.record(durationNanos, java.util.concurrent.TimeUnit.NANOSECONDS);
    }

    public void incrementAlerts(String ruleName) {
        Counter counter = alertCounters.computeIfAbsent(ruleName, name ->
            Counter.builder("risk_engine.alerts")
                .description("Number of alerts generated")
                .tag("rule", name)
                .register(meterRegistry)
        );
        counter.increment();
    }

    public void incrementErrors() {
        errorCounter.increment();
    }

    public void incrementTradesProcessed() {
        tradesProcessedCounter.increment();
    }
}
