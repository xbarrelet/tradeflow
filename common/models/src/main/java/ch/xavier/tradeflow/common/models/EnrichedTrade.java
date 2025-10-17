package ch.xavier.tradeflow.common.models;

import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;
import java.util.List;

@Serdeable
public record EnrichedTrade(
    Trade originalTrade,
    BigDecimal vwap,
    BigDecimal spread,
    String volumeBucket,
    BigDecimal buyPressureRatio,
    BigDecimal priceMomentum,
    BigDecimal volatilityScore,
    BigDecimal anomalyScore,
    VolumeProfile volumeProfile,
    List<String> triggeredRules
) {
    public EnrichedTrade {
        if (originalTrade == null) {
            throw new IllegalArgumentException("Original trade cannot be null");
        }
        if (triggeredRules == null) {
            triggeredRules = List.of();
        }
    }
}
