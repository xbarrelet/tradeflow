package ch.xavier.tradeflow.analytics.application;

import ch.xavier.tradeflow.analytics.domain.models.ArbitrageOpportunity;
import ch.xavier.tradeflow.analytics.domain.models.MarketQuote;
import ch.xavier.tradeflow.analytics.domain.models.OrderbookPressure;
import ch.xavier.tradeflow.analytics.infrastructure.repository.MarketSnapshotRepository;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

@Singleton
public class MarketSnapshotService {

    private final MarketSnapshotRepository marketSnapshotRepository;

    public MarketSnapshotService(MarketSnapshotRepository marketSnapshotRepository) {
        this.marketSnapshotRepository = marketSnapshotRepository;
    }

    public Flux<MarketQuote> getLatestQuotes(String symbols) {
        List<String> symbolList = symbols.isEmpty()
                ? Collections.emptyList()
                : Arrays.asList(symbols.split(","));
        return marketSnapshotRepository.findLatestQuotes(symbolList);
    }

    public Flux<OrderbookPressure> getOrderbookPressure(String symbol, String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return marketSnapshotRepository.findOrderbookPressure(symbol, interval);
    }

    public Flux<ArbitrageOpportunity> getArbitrageOpportunities(
            String symbol,
            Double minSpreadPercent,
            String lookback) {

        String interval = convertLookbackToInterval(lookback);
        return marketSnapshotRepository.findArbitrageOpportunities(symbol, minSpreadPercent, interval);
    }

    private String convertLookbackToInterval(String lookback) {
        return switch (lookback) {
            case "1h" -> "1 HOUR";
            case "24h" -> "24 HOUR";
            default -> "1 HOUR";
        };
    }
}
