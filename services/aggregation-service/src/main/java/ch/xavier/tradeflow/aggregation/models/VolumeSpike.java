package ch.xavier.tradeflow.aggregation.models;

import io.micronaut.serde.annotation.Serdeable;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a detected volume spike event.
 * Triggered when current volume significantly exceeds historical average.
 */
@Serdeable
public record VolumeSpike(
        Instant timestamp,
        String symbol,
        String exchange,
        BigDecimal currentVolume,
        BigDecimal averageVolume,
        BigDecimal spikeRatio,
        String severity
) {}
