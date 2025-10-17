package ch.xavier.tradeflow.risk.kafka;

import ch.xavier.tradeflow.common.models.RiskAlert;
import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.configuration.kafka.annotation.Topic;
import reactor.core.publisher.Mono;

@KafkaClient
public interface RiskAlertProducer {

    @Topic("risk-alerts")
    Mono<RiskAlert> publish(RiskAlert alert);
}
