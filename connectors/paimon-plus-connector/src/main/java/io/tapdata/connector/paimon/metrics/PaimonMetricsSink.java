package io.tapdata.connector.paimon.metrics;

import java.util.List;

/**
 * Pluggable metrics output SPI. ALL callbacks run strictly in FIFO order on this sink's isolated
 * bounded async mailbox worker, never on business, Compaction, DDL, STOP, or scheduler threads.
 */
public interface PaimonMetricsSink extends AutoCloseable {

    void onEvent(PaimonMetricEvent event);

    default void onMetricRegistered(
            MetricScopeId scope, PaimonMetricDescriptor descriptor, ReadOnlyMetric metric) {}

    default void onMetricGroupClosed(MetricScopeId scope, String groupName) {}

    /**
     * Called automatically when this sink's bounded mailbox recovers after EITHER a lifecycle
     * overflow OR a failed onMetricRegistered/onMetricGroupClosed callback (in both cases, stale
     * queued lifecycle commands are purged under mailboxLock and needsReconcile=true triggers
     * bounded backoff self-wakeup even on an idle mailbox — R3-P1-02 / R4-P1-05 / M23).
     * Pull/registry sinks MUST replace their active series map with authoritativeLiveMetrics;
     * LogMetricsSink documents a no-op since it holds no series map. If onReconcile throws,
     * dispatcher increments sinkFailures, keeps needsReconcile=true, retries on backoff wakeup, and
     * wakes immediately for a final close reconcile barrier before sink.close().
     */
    default void onReconcile(
            long snapshotVersion, List<RegisteredMetricEntry> authoritativeLiveMetrics) {}

    @Override
    default void close() {}
}
