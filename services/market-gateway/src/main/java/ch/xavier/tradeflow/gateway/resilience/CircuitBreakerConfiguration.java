package ch.xavier.tradeflow.gateway.resilience;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import jakarta.inject.Singleton;

import java.time.Duration;

/**
 * Circuit breaker configuration for Kafka publishing.
 * Prevents overwhelming Kafka when it's experiencing issues.
 */
@Factory
public class CircuitBreakerConfiguration {

    @Bean
    @Singleton
    public CircuitBreakerRegistry circuitBreakerRegistry() {
        return CircuitBreakerRegistry.ofDefaults();
    }

    @Bean
    @Singleton
    public CircuitBreaker kafkaCircuitBreaker(CircuitBreakerRegistry registry) {
        var config = io.github.resilience4j.circuitbreaker.CircuitBreakerConfig.custom()
                        .failureRateThreshold(50) // Open circuit if 50% of calls fail
                        .waitDurationInOpenState(Duration.ofSeconds(30)) // Wait 30s before trying again
                        .slidingWindowSize(100) // Look at last 100 calls
                        .minimumNumberOfCalls(10) // Need at least 10 calls before calculating failure rate
                        .permittedNumberOfCallsInHalfOpenState(5) // Allow 5 test calls in half-open state
                        .slowCallDurationThreshold(Duration.ofSeconds(2)) // Calls slower than 2s are considered slow
                        .slowCallRateThreshold(50) // Open if 50% of calls are slow
                        .build();

        return registry.circuitBreaker("kafka-publisher", config);
    }
}
