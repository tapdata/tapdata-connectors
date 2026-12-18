package io.tapdata.connector.doris.streamload;

import java.math.BigDecimal;
import java.util.Map;

/** Immutable, node-wide thresholds. Read raw values before any numeric coercion. */
final class DorisBatchOptions {
    final boolean disk;
    final int maxRows;
    final long maxBytes;
    final int flushIntervalMs;
    final int uploadConcurrency;

    // The capacity threshold counts serialized bytes across all tables. Allow heap
    // for both windows, upload copies and metadata. Per-table limits are separate.
    DorisBatchOptions(Map<String, ?> node) {
        Object value = node == null ? null : node.get("asyncCacheMode");
        String mode = value == null ? "" : value.toString().trim();
        disk = mode.isEmpty() || "disk".equals(mode);
        if (!disk && !"memory".equals(mode)) {
            throw new IllegalArgumentException("asyncCacheMode must be memory or disk");
        }
        maxRows = integer(node, "asyncBatchRows", 10000, 1, 50000);
        maxBytes = (long) integer(node, "asyncBatchSizeMiB", 64, 1, disk ? 2048 : 128) << 20;
        flushIntervalMs = integer(node, "asyncFlushIntervalMs", 5000, 1000, 60000);
        uploadConcurrency = integer(node, "asyncUploadConcurrency", 12, 1, 128);
    }

    private static int integer(Map<String, ?> node, String key, int fallback, int min, int max) {
        Object raw = node == null ? null : node.get(key);
        if (raw == null || (raw instanceof String && raw.toString().trim().isEmpty())) {
            return fallback;
        }
        String message = key + " must be an integer between " + min + " and " + max;
        int value;
        try {
            value = new BigDecimal(raw.toString().trim()).intValueExact();
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IllegalArgumentException(message, e);
        }
        if (value < min || value > max) {
            throw new IllegalArgumentException(message);
        }
        return value;
    }
}
