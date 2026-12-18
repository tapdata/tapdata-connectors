package io.tapdata.connector.doris.streamload;

import java.math.BigDecimal;
import java.util.Map;

/** Immutable, node-wide thresholds. Read raw values before any numeric coercion. */
final class DorisBatchOptions {
    final int maxRows;
    final long maxBytes;
    final int flushIntervalMs;
    final int uploadConcurrency;

    DorisBatchOptions(Map<String, ?> node) {
        maxRows = integer(node, "asyncBatchRows", 10000, 1, 100000);
        maxBytes = (long) integer(node, "asyncBatchSizeMiB", 64, 1, 256) << 20;
        flushIntervalMs = integer(node, "asyncFlushIntervalMs", 5000, 100, 60000);
        uploadConcurrency = integer(node, "asyncUploadConcurrency", 12, 1, 32);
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
