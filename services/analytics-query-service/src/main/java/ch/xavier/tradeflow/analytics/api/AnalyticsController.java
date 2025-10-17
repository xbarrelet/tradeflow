package ch.xavier.tradeflow.analytics.api;

import ch.xavier.tradeflow.analytics.application.AnalyticsService;
import ch.xavier.tradeflow.analytics.domain.models.*;
import io.micronaut.http.annotation.*;
import io.micronaut.validation.Validated;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import reactor.core.publisher.Flux;

@Controller("/api/v1/analytics")
@Tag(name = "Advanced Analytics")
@Validated
public class AnalyticsController {

    private final AnalyticsService analyticsService;

    public AnalyticsController(AnalyticsService analyticsService) {
        this.analyticsService = analyticsService;
    }

    @Get("/whale-activity/{symbol}")
    @Operation(summary = "Get whale trading activity",
               description = "Returns large trade activity for whale detection")
    public Flux<WhaleActivity> getWhaleActivity(
            @PathVariable String symbol,
            @QueryValue(defaultValue = "24h") String lookback) {

        return analyticsService.getWhaleActivity(symbol, lookback);
    }

    @Get("/anomalies/{symbol}")
    @Operation(summary = "Get price anomalies",
               description = "Returns trades with unusual prices")
    public Flux<Anomaly> getAnomalies(
            @PathVariable String symbol,
            @QueryValue(defaultValue = "2.0") Double minZScore,
            @QueryValue(defaultValue = "1h") String lookback) {

        return analyticsService.getAnomalies(symbol, minZScore, lookback);
    }

    @Get("/volume/breakdown")
    @Operation(summary = "Get volume breakdown by exchange",
               description = "Returns trading volume analysis across exchanges with market share")
    public Flux<VolumeBreakdown> getVolumeBreakdown(
            @QueryValue String symbol,
            @QueryValue(defaultValue = "24h") String lookback) {

        return analyticsService.getVolumeBreakdown(symbol, lookback);
    }

    @Get("/rankings/volatility")
    @Operation(summary = "Get volatility rankings",
               description = "Returns symbols ranked by price volatility")
    public Flux<VolatilityRanking> getVolatilityRankings(
            @QueryValue(defaultValue = "20") Integer top,
            @QueryValue(defaultValue = "24h") String lookback) {

        return analyticsService.getVolatilityRankings(top, lookback);
    }

    @Get("/orderflow/{symbol}")
    @Operation(summary = "Get order flow analysis",
               description = "Returns buy/sell pressure trends over time")
    public Flux<OrderFlow> getOrderFlow(
            @PathVariable String symbol,
            @QueryValue(defaultValue = "1h") String lookback) {

        return analyticsService.getOrderFlow(symbol, lookback);
    }

    @Get("/heatmap/activity")
    @Operation(summary = "Get market activity heatmap data",
               description = "Returns trading activity patterns for heatmap visualization")
    public Flux<ActivityHeatmap> getActivityHeatmap(
            @QueryValue(defaultValue = "24h") String lookback) {

        return analyticsService.getActivityHeatmap(lookback);
    }
}
