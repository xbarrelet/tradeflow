package ch.xavier.tradeflow.risk.health;

import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.management.health.indicator.HealthResult;
import jakarta.inject.Singleton;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Singleton
public class RiskEngineHealthIndicator implements HealthIndicator {

    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final AtomicLong lastProcessedTimestamp = new AtomicLong(0);

    @Override
    public Publisher<HealthResult> getResult() {
        boolean isHealthy = ready.get();
        long lastProcessed = lastProcessedTimestamp.get();
        long timeSinceLastProcess = System.currentTimeMillis() - lastProcessed;

        HealthResult.Builder builder = HealthResult.builder("risk-engine");

        if (isHealthy && (lastProcessed == 0 || timeSinceLastProcess < 60000)) {
            Map<String, Object> details = new HashMap<>();
            details.put("ready", true);
            details.put("lastProcessedMs", lastProcessed);
            builder.status(HealthStatus.UP).details(details);
        } else if (!isHealthy) {
            Map<String, Object> details = new HashMap<>();
            details.put("ready", false);
            details.put("reason", "Not yet initialized");
            builder.status(HealthStatus.DOWN).details(details);
        } else {
            Map<String, Object> details = new HashMap<>();
            details.put("warning", "No trades processed recently");
            details.put("timeSinceLastProcessMs", timeSinceLastProcess);
            builder.status(HealthStatus.UP).details(details);
        }

        return Mono.just(builder.build());
    }

    public void markReady() {
        ready.set(true);
    }

    public void markProcessed() {
        lastProcessedTimestamp.set(System.currentTimeMillis());
    }
}
