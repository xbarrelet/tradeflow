package ch.xavier.tradeflow.gateway.health;

import ch.xavier.tradeflow.gateway.MarketGateway;
import ch.xavier.tradeflow.gateway.connector.ExchangeConnector;
import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.management.health.indicator.HealthResult;
import jakarta.inject.Singleton;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;

/**
 * Health indicator for the Market Gateway.
 * Reports the status of all exchange connectors.
 */
@Singleton
public class GatewayHealthIndicator implements HealthIndicator {

    private final MarketGateway gateway;

    public GatewayHealthIndicator(MarketGateway gateway) {
        this.gateway = gateway;
    }

    @Override
    public Publisher<HealthResult> getResult() {
        return Mono.fromCallable(() -> {
            Map<String, Object> details = new HashMap<>();

            boolean allConnected = true;
            for (ExchangeConnector connector : gateway.getConnectors()) {
                String exchangeName = connector.getExchangeName();
                boolean connected = connector.isConnected();

                details.put(exchangeName.toLowerCase() + ".connected", connected);

                if (!connected) {
                    allConnected = false;
                }
            }

            details.put("gateway.running", gateway.isRunning());
            details.put("connector.count", gateway.getConnectors().size());

            HealthStatus status = allConnected && gateway.isRunning()
                    ? HealthStatus.UP
                    : HealthStatus.DOWN;

            return HealthResult.builder("market-gateway", status)
                    .details(details)
                    .build();
        });
    }
}
