package ch.xavier.tradeflow.common.models;

import java.math.BigDecimal;
import java.util.Map;

public record VolumeProfile(
    BigDecimal volume1m,
    BigDecimal volume5m,
    BigDecimal volume1h,
    Map<BigDecimal, BigDecimal> priceDistribution
) {
    public VolumeProfile {
        if (volume1m == null || volume5m == null || volume1h == null) {
            throw new IllegalArgumentException("Volume values cannot be null");
        }
        if (priceDistribution == null) {
            priceDistribution = Map.of();
        }
    }
}
