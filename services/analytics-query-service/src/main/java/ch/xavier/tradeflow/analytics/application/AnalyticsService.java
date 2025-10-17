package ch.xavier.tradeflow.analytics.application;

import ch.xavier.tradeflow.analytics.domain.models.*;
import ch.xavier.tradeflow.analytics.infrastructure.repository.AnalyticsRepository;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;

@Singleton
public class AnalyticsService {

    private final AnalyticsRepository analyticsRepository;

    public AnalyticsService(AnalyticsRepository analyticsRepository) {
        this.analyticsRepository = analyticsRepository;
    }

    public Flux<WhaleActivity> getWhaleActivity(String symbol, String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return analyticsRepository.findWhaleActivity(symbol, interval);
    }

    public Flux<Anomaly> getAnomalies(String symbol, Double minZScore, String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return analyticsRepository.findAnomalies(symbol, minZScore, interval);
    }

    public Flux<VolumeBreakdown> getVolumeBreakdown(String symbol, String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return analyticsRepository.findVolumeBreakdown(symbol, interval);
    }

    public Flux<VolatilityRanking> getVolatilityRankings(Integer top, String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return analyticsRepository.findVolatilityRankings(top, interval);
    }

    public Flux<OrderFlow> getOrderFlow(String symbol, String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return analyticsRepository.findOrderFlow(symbol, interval);
    }

    public Flux<ActivityHeatmap> getActivityHeatmap(String lookback) {
        String interval = convertLookbackToInterval(lookback);
        return analyticsRepository.findActivityHeatmap(interval);
    }

    private String convertLookbackToInterval(String lookback) {
        return switch (lookback) {
            case "1h" -> "1 HOUR";
            case "24h" -> "24 HOUR";
            default -> "1 HOUR";
        };
    }
}
