package io.tapdata.connector.doris.streamload;

import java.math.BigDecimal;
import java.util.Map;

final class DorisBatchOptions {
    final boolean disk;
    final boolean keepLastSameColumnUpdate;
    final long flushSizeBytes;
    final int flushTimeoutSeconds;
    final long minuteLimitBytes;

    DorisBatchOptions(Map<String, ?> node) {
        Object value = node == null ? null : node.get("asyncCacheMode");
        String mode = value == null ? "" : value.toString().trim();
        disk = mode.isEmpty() || "disk".equals(mode);
        keepLastSameColumnUpdate = node != null
                && Boolean.parseBoolean(String.valueOf(node.get("keepLastSameColumnUpdate")));
        if (!disk && !"memory".equals(mode)) {
            throw new IllegalArgumentException("asyncCacheMode must be memory or disk");
        }
        // Existing tasks may still carry the previous size and millisecond fields.
        int max = disk ? 2048 : 128;
        flushSizeBytes = (long) (missing(node, "flushSizeMB")
                ? integer(node, "asyncBatchSizeMiB", 100, 1, max)
                : integer(node, "flushSizeMB", 100, 1, max)) << 20;
        flushTimeoutSeconds = missing(node, "flushTimeoutSeconds")
                ? (integer(node, "asyncFlushIntervalMs", 30000, 1000, 60000) + 999) / 1000
                : integer(node, "flushTimeoutSeconds", 30, 1, 3600);
        minuteLimitBytes = (long) integer(node, "minuteLimitMB", 0, 0, 10000) << 20;
    }

    private static boolean missing(Map<String, ?> node, String key) {
        return node == null || node.get(key) == null || node.get(key).toString().trim().isEmpty();
    }

    private static int integer(Map<String, ?> node, String key, int fallback, int min, int max) {
        if (missing(node, key)) {
            return fallback;
        }
        String message = key + " must be an integer between " + min + " and " + max;
        int value;
        try {
            value = new BigDecimal(node.get(key).toString().trim()).intValueExact();
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IllegalArgumentException(message, e);
        }
        if (value < min || value > max) {
            throw new IllegalArgumentException(message);
        }
        return value;
    }
}
