package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.MarketEvent;
import reactor.core.publisher.Mono;

/**
 * Service interface for enriching market events with additional calculated data.
 * Implementations should be stateless and thread-safe.
 *
 * @param <T> The type of market event to enrich
 * @param <R> The enriched result type
 */
public interface EnrichmentService<T extends MarketEvent, R> {

    /**
     * Enriches a market event with additional calculated metrics.
     *
     * @param event The market event to enrich
     * @return A Mono emitting the enriched event
     */
    Mono<R> enrich(T event);

    /**
     * Returns the type of event this service can enrich.
     *
     * @return The event class type
     */
    Class<T> supportedEventType();
}
