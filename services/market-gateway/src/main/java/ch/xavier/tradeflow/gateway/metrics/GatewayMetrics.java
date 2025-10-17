package ch.xavier.tradeflow.gateway.metrics;

import ch.xavier.tradeflow.gateway.MarketGateway;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.inject.Singleton;

/**
 * Custom metrics for the Market Gateway.
 */
@Singleton
public class GatewayMetrics {

    public GatewayMetrics(MarketGateway gateway, MeterRegistry registry) {
        Gauge.builder("gateway.connectors.active", gateway, g -> (double) g.getConnectors().size())
                .description("Number of active exchange connectors")
                .baseUnit("connectors")
                .tag("type", "exchange")
                .register(registry);

        Gauge.builder("gateway.running", gateway, g -> g.isRunning() ? 1.0 : 0.0)
                .description("Whether the gateway is currently running")
                .baseUnit("status")
                .register(registry);
    }
}
