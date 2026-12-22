package io.tapdata.connector.paimon.metrics;

/**
 * Owned by one table policy. Detach the entire pending batch under the policy lock before dispatch.
 */
final class ThrottledBatchState {
    boolean hasDirectEmit;
    long lastDirectEmitNanos;
    boolean hasPendingWindow;
    long windowStartedNanos;
    long aggregatedCount;
    long totalDurationMs;
    long maxDurationMs;
    long filesAdded;
    long deltaRecords;
    long beforeFiles;
    long afterFiles;
    long beforeBytes;
    long afterBytes;

    void direct(long now) {
        hasDirectEmit = true;
        lastDirectEmitNanos = now;
    }

    boolean shouldAggregate(long now, long windowNanos) {
        return hasDirectEmit && now - lastDirectEmitNanos < windowNanos;
    }

    boolean aggregate(long durationMs) {
        boolean first = !hasPendingWindow;
        if (first) {
            hasPendingWindow = true;
            windowStartedNanos = lastDirectEmitNanos;
        }
        aggregatedCount++;
        totalDurationMs += durationMs;
        maxDurationMs = Math.max(maxDurationMs, durationMs);
        return first;
    }
}
