package ch.xavier.tradeflow.risk.kafka;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import io.micronaut.configuration.kafka.annotation.KafkaListener;
import io.micronaut.configuration.kafka.annotation.Topic;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Singleton
@KafkaListener(groupId = "risk-engine")
public class EnrichedTradeConsumer {
    private static final Logger LOG = LoggerFactory.getLogger(EnrichedTradeConsumer.class);

    private final Sinks.Many<EnrichedTrade> tradeSink = Sinks.many().multicast().onBackpressureBuffer();

    @Topic("enriched-trades")
    public void receive(EnrichedTrade trade) {
        LOG.debug("Received enriched trade: {} {}", trade.originalTrade().symbol(), trade.originalTrade().price());
        tradeSink.tryEmitNext(trade);
    }

    public Flux<EnrichedTrade> consume() {
        return tradeSink.asFlux();
    }
}
