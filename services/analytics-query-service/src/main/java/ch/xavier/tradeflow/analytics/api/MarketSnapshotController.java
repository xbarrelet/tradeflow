package ch.xavier.tradeflow.analytics.api;

import ch.xavier.tradeflow.analytics.application.MarketSnapshotService;
import ch.xavier.tradeflow.analytics.domain.models.ArbitrageOpportunity;
import ch.xavier.tradeflow.analytics.domain.models.MarketQuote;
import ch.xavier.tradeflow.analytics.domain.models.OrderbookPressure;
import io.micronaut.http.annotation.*;
import io.micronaut.validation.Validated;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import reactor.core.publisher.Flux;

@Controller("/api/v1/market")
@Tag(name = "Market Snapshots")
@Validated
public class MarketSnapshotController {

    private final MarketSnapshotService marketSnapshotService;

    public MarketSnapshotController(MarketSnapshotService marketSnapshotService) {
        this.marketSnapshotService = marketSnapshotService;
    }

    @Get("/quotes/latest")
    @Operation(summary = "Get latest orderbook quotes",
               description = "Returns current best bid/ask prices across exchanges")
    public Flux<MarketQuote> getLatestQuotes(@QueryValue(defaultValue = "") String symbols) {
        return marketSnapshotService.getLatestQuotes(symbols);
    }

    @Get("/orderbook/pressure/{symbol}")
    @Operation(summary = "Get orderbook buy/sell pressure",
               description = "Returns order book imbalance indicating buying or selling pressure")
    public Flux<OrderbookPressure> getOrderbookPressure(
            @PathVariable String symbol,
            @QueryValue(defaultValue = "1h") String lookback) {

        return marketSnapshotService.getOrderbookPressure(symbol, lookback);
    }

    @Get("/arbitrage")
    @Operation(summary = "Get arbitrage opportunities",
               description = "Returns cross-exchange price differences for arbitrage trading")
    public Flux<ArbitrageOpportunity> getArbitrageOpportunities(
            @QueryValue(defaultValue = "") String symbol,
            @QueryValue(defaultValue = "0.5") Double minSpreadPercent,
            @QueryValue(defaultValue = "1h") String lookback) {

        return marketSnapshotService.getArbitrageOpportunities(symbol, minSpreadPercent, lookback);
    }
}
