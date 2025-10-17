package ch.xavier.tradeflow.risk.domain;

import ch.xavier.tradeflow.common.models.EnrichedTrade;

public record Action(
    Severity severity,
    String messageTemplate
) {
    public String formatMessage(EnrichedTrade trade) {
        return messageTemplate
            .replace("{symbol}", trade.originalTrade().symbol())
            .replace("{volume}", trade.originalTrade().quantity().toString())
            .replace("{price}", trade.originalTrade().price().toString())
            .replace("{exchange}", trade.originalTrade().exchange());
    }
}
