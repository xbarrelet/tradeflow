package ch.xavier.tradeflow.analytics.api;

import ch.xavier.tradeflow.analytics.application.VwapQueryService;
import ch.xavier.tradeflow.analytics.domain.models.HistoricalVwap;
import ch.xavier.tradeflow.analytics.domain.models.VwapComparison;
import ch.xavier.tradeflow.analytics.domain.models.VwapData;
import io.micronaut.http.annotation.*;
import io.micronaut.validation.Validated;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import reactor.core.publisher.Flux;

@Controller("/api/v1/vwap")
@Tag(name = "VWAP Analytics")
@Validated
public class VwapController {

    private final VwapQueryService vwapQueryService;

    public VwapController(VwapQueryService vwapQueryService) {
        this.vwapQueryService = vwapQueryService;
    }

    @Get("/{symbol}/realtime")
    @Operation(summary = "Get real-time VWAP from enriched trades",
               description = "Returns VWAP calculated in real-time by Trade Processor")
    public Flux<VwapData> getRealtimeVwap(
            @PathVariable String symbol,
            @QueryValue(defaultValue = "1h") @Pattern(regexp = "1h|6h|24h") String lookback,
            @QueryValue(defaultValue = "100") @Min(1) Integer limit) {

        return vwapQueryService.getRealtimeVwap(symbol, lookback, limit);
    }

    @Get("/{symbol}/historical")
    @Operation(summary = "Get historical VWAP from materialized views",
               description = "Returns VWAP aggregated by ClickHouse from raw trades")
    public Flux<HistoricalVwap> getHistoricalVwap(
            @PathVariable String symbol,
            @QueryValue(defaultValue = "1m") @Pattern(regexp = "1m|5m|1h") String timeframe,
            @QueryValue(defaultValue = "24h") String lookback,
            @QueryValue(defaultValue = "100") @Min(1) Integer limit) {

        return vwapQueryService.getHistoricalVwap(symbol, timeframe, lookback, limit);
    }

    @Get("/compare")
    @Operation(summary = "Compare VWAP across symbols",
               description = "Returns comparative VWAP analysis for multiple symbols")
    public Flux<VwapComparison> compareVwap(
            @QueryValue String symbols,
            @QueryValue(defaultValue = "1h") String timeframe,
            @QueryValue(defaultValue = "1h") String lookback) {

        return vwapQueryService.compareVwap(symbols, lookback);
    }
}
