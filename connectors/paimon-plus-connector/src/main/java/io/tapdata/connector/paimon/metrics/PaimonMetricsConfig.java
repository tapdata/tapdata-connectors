package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.config.PaimonConfig;

import java.math.BigDecimal;
import java.util.Map;

/** Only the switch and reporting period are configurable in V1. */
public final class PaimonMetricsConfig {
    public final boolean enableMetrics;
    public final int reportIntervalSeconds;
    public final long gaugeRefreshMinIntervalMs = 5_000L;
    public final long commitThrottleWindowMs = 10_000L;
    public final long compactionThrottleWindowMs = 30_000L;
    public final long compactionSlowBypassMs = 30_000L;
    public final long compactionInProgressIntervalMs = 30_000L;
    public final long compactionQueueCheckIntervalMs = 30_000L;
    public final long alertCooldownMs = 300_000L;
    public final long slowCommitThresholdMs = 10_000L;
    public final long slowCompactionThresholdMs = 60_000L;
    public final long largeCompactionBypassBytes = 256L << 20;
    public final long bufferPreemptSurgeThreshold = 3L;
    public final double bufferHighWatermarkPct = 85.0;
    public final long level0BacklogThreshold = 20L;
    public final long compactionQueueBacklogThreshold = 8L;
    public final long maxSampleStalenessMs = 600_000L;
    public final int engineLogQueueCapacity = 1024;
    public final int taskLogQueueCapacity = 256;
    public final int taskLogPriorityHeadroom = 32;
    public final int sinkMailboxCapacity = 1024;
    public final int windowLatencyReservoirSize = 256;
    public final int maxAlertKeys = 4096;
    public final int maxTrackedTables = 1024;

    private PaimonMetricsConfig(PaimonConfig config) {
        enableMetrics = enabled(config.getEnableMetrics());
        reportIntervalSeconds = interval(config.getMetricsReportIntervalSeconds());
        validateTableOverrides(config.getTableConfig(), enableMetrics, reportIntervalSeconds);
    }

    public static void validateTableOverrides(
            Map<String, ? extends Map<String, Object>> tableConfig,
            boolean enableMetrics,
            int reportIntervalSeconds) {
        if (tableConfig != null) {
            for (Map<String, Object> table : tableConfig.values()) {
                if (table == null) continue;
                try {
                    if ((!table.containsKey("enableMetrics")
                                    || enabled(table.get("enableMetrics")) == enableMetrics)
                            && (!table.containsKey("metricsReportIntervalSeconds")
                                    || interval(table.get("metricsReportIntervalSeconds"))
                                            == reportIntervalSeconds)) {
                        continue;
                    }
                } catch (IllegalArgumentException invalid) {
                    // Use the same message for invalid and unequal overrides.
                }
                throw new IllegalArgumentException(
                        "Metrics settings do not support table overrides");
            }
        }
    }

    public static PaimonMetricsConfig from(PaimonConfig config) {
        return new PaimonMetricsConfig(config);
    }

    public static boolean enabled(Object value) {
        if (value == null) return true;
        if (value instanceof Boolean) return (Boolean) value;
        if (value instanceof String) {
            String text = ((String) value).trim();
            if ("true".equalsIgnoreCase(text)) return true;
            if ("false".equalsIgnoreCase(text)) return false;
        }
        throw new IllegalArgumentException("enableMetrics must be true or false");
    }

    public static int interval(Object value) {
        if (value == null) return 180;
        if (value instanceof Number || value instanceof String) {
            try {
                int seconds = new BigDecimal(value.toString().trim()).intValueExact();
                if (seconds >= 10 && seconds <= 86400) return seconds;
            } catch (NumberFormatException | ArithmeticException invalid) {
                // Reject before bean mapping can truncate a fractional or overflowing value.
            }
        }
        throw new IllegalArgumentException(
                "metricsReportIntervalSeconds must be an integer in [10, 86400]");
    }
}
