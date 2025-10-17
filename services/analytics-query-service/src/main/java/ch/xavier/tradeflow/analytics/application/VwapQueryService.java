package ch.xavier.tradeflow.analytics.application;

import ch.xavier.tradeflow.analytics.domain.models.HistoricalVwap;
import ch.xavier.tradeflow.analytics.domain.models.VwapComparison;
import ch.xavier.tradeflow.analytics.domain.models.VwapData;
import ch.xavier.tradeflow.analytics.infrastructure.repository.VwapRepository;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;

import java.util.Arrays;
import java.util.List;

@Singleton
public class VwapQueryService {

    private final VwapRepository vwapRepository;

    public VwapQueryService(VwapRepository vwapRepository) {
        this.vwapRepository = vwapRepository;
    }

    public Flux<VwapData> getRealtimeVwap(String symbol, String lookback, Integer limit) {
        String interval = convertLookbackToInterval(lookback);
        return vwapRepository.findRealtimeVwap(symbol, interval, limit);
    }

    public Flux<HistoricalVwap> getHistoricalVwap(
            String symbol,
            String timeframe,
            String lookback,
            Integer limit) {

        String view = switch (timeframe) {
            case "1m" -> "vwap_1m";
            case "5m" -> "vwap_5m";
            case "1h" -> "vwap_1h";
            default -> "vwap_1m";
        };

        String timeColumn = switch (timeframe) {
            case "1m" -> "minute";
            case "5m" -> "period";
            case "1h" -> "hour";
            default -> "minute";
        };

        String interval = convertLookbackToInterval(lookback);
        return vwapRepository.findHistoricalVwap(symbol, view, timeColumn, interval, limit);
    }

    public Flux<VwapComparison> compareVwap(String symbols, String lookback) {
        List<String> symbolList = Arrays.asList(symbols.split(","));
        String interval = convertLookbackToInterval(lookback);
        return vwapRepository.compareVwap(symbolList, interval);
    }

    private String convertLookbackToInterval(String lookback) {
        return switch (lookback) {
            case "1h" -> "1 HOUR";
            case "6h" -> "6 HOUR";
            case "24h" -> "24 HOUR";
            default -> "1 HOUR";
        };
    }
}
