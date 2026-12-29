package io.tapdata.connector.paimon.metrics;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

final class CommitMetricsPolicy {
    private final PaimonTableMetricsCollector table;
    private final long interval;
    private ThrottledBatchState batch = new ThrottledBatchState();
    private final AtomicLong added = new AtomicLong(), deleted = new AtomicLong();
    private final AtomicLong[][] results = new AtomicLong[CommitTrigger.values().length][2];
    private volatile long lastAttempts = -1;
    private long callSequence;
    CommitObservation.Attempt current;
    CommitObservation last;

    CommitMetricsPolicy(PaimonTableMetricsCollector table) {
        this.table = table;
        interval = TimeUnit.MILLISECONDS.toNanos(table.coordinator.config.commitThrottleWindowMs);
        for (AtomicLong[] pair : results) {
            pair[0] = new AtomicLong();
            pair[1] = new AtomicLong();
        }
    }

    void export() {
        for (CommitTrigger trigger : CommitTrigger.values()) {
            for (int i = 0; i < 2; i++) {
                Map<String, String> labels = new LinkedHashMap<>();
                labels.put("trigger", trigger.name());
                labels.put("result", i == 0 ? "success" : "failed");
                table.scope.export(
                        "commit",
                        "commits_total",
                        labels,
                        (ReadOnlyCounter) results[trigger.ordinal()][i]::get);
            }
        }
        Map<String, String> empty = Collections.emptyMap();
        table.scope.export(
                "commit", "commit_files_added_total", empty, (ReadOnlyCounter) added::get);
        table.scope.export(
                "commit", "commit_files_deleted_total", empty, (ReadOnlyCounter) deleted::get);
        table.scope.export(
                "commit",
                "commit_last_attempts",
                empty,
                PaimonMetricsRegistry.gauge(() -> lastAttempts));
        table.scope.export(
                "commit", "commit_duration_seconds", empty, table.scope.commitLatencyHandle());
    }

    long nextCall() {
        return ++callSequence;
    }

    void record(CommitObservation o, long now) {
        last = o;
        results[o.trigger.ordinal()][o.failureStage == null ? 0 : 1].incrementAndGet();
        CommitMetricSnapshot k = o.kernelSnapshot;
        if (o.kernelRetryProven) {
            lastAttempts = k.attempts;
            // A higher identifier cannot be issued while the preceding envelope is pending.
            if (o.identifier > table.generation.lastConfirmedFileCommitId) {
                table.generation.lastConfirmedFileCommitId = o.identifier;
                added.addAndGet(k.filesAdded);
                deleted.addAndGet(k.filesDeleted);
            }
        }
        boolean ordinary =
                o.nativeCommitStatus == NativeCommitStatus.DIRECT_CONFIRMED
                        && o.logicalCommitStatus == LogicalCommitStatus.CONFIRMED
                        && o.kernelRetryProven
                        && o.connectorRetryCount == 0
                        && o.kernelRetryCount == 0
                        && o.connectorDurationMs < table.coordinator.config.slowCommitThresholdMs
                        && !o.compactionPayloadProven;
        ThrottledBatchState previous;
        synchronized (this) {
            if (ordinary && batch.shouldAggregate(now, interval)) {
                boolean first = batch.aggregate(o.connectorDurationMs);
                batch.filesAdded += k.filesAdded;
                batch.deltaRecords += k.deltaRecordsAppended;
                if (first) {
                    ThrottledBatchState expected = batch;
                    table.commitDeadline.arm(
                            batch.windowStartedNanos + interval, () -> flush(expected));
                }
                return;
            }
            previous = detach();
            if (o.logicalCommitStatus == LogicalCommitStatus.CONFIRMED && o.kernelRetryProven) {
                batch.direct(now);
            }
        }
        summary(previous, now);
        Map<String, Object> fields = table.fields();
        fields.put("trigger", o.trigger.name());
        fields.put("nativeCommitStatus", o.nativeCommitStatus.name());
        fields.put("stateSaveStatus", o.stateSaveStatus.name());
        fields.put("logicalCommitStatus", o.logicalCommitStatus.name());
        fields.put("nativeCommitCalls", o.nativeCommitCalls);
        fields.put("connectorRetryCount", o.connectorRetryCount);
        fields.put("durationMs", o.connectorDurationMs);
        fields.put(
                "commitDurationP95Ms",
                k == null ? table.scope.commitLatency().windowP95Millis() : k.commitDurationP95Ms);
        if (o.kernelRetryProven) {
            fields.put("kernelRetryCount", o.kernelRetryCount);
            fields.put("kernelDurationMs", k.kernelLastDurationMs);
            fields.put("attempts", k.attempts);
            fields.put("snapshots", k.generatedSnapshots);
            fields.put("partitionsWritten", k.partitionsWritten);
            fields.put("bucketsWritten", k.bucketsWritten);
            fields.put("filesAdded", k.filesAdded);
            fields.put("filesDeleted", k.filesDeleted);
            fields.put("filesAppended", k.filesAppended);
            fields.put("deltaRecordsAppended", k.deltaRecordsAppended);
            fields.put("changelogFilesAppended", k.changelogFilesAppended);
            fields.put("changelogRecordsAppended", k.changelogRecordsAppended);
        }
        if (o.compactionPayloadProven) {
            fields.put("compactIndexFilesPresent", o.compactIndexFilesPresent);
            if (k != null) {
                fields.put("filesCommitCompacted", k.filesCommitCompacted);
                fields.put("deltaRecordsCompacted", k.deltaRecordsCompacted);
                fields.put("changelogFilesCommitCompacted", k.changelogFilesCommitCompacted);
                fields.put("changelogRecordsCommitCompacted", k.changelogRecordsCommitCompacted);
                fields.put("compactionInputBytes", k.compactionInputBytes);
                fields.put("compactionOutputBytes", k.compactionOutputBytes);
            }
        }
        table.emit(EventType.COMMIT_COMPLETED, fields);
    }

    private ThrottledBatchState detach() {
        ThrottledBatchState old = batch;
        batch = new ThrottledBatchState();
        table.commitDeadline.cancel();
        return old;
    }

    void flush(ThrottledBatchState expected) {
        ThrottledBatchState old;
        synchronized (this) {
            if (!batch.hasPendingWindow || (expected != null && expected != batch)) return;
            old = detach();
        }
        summary(old, table.coordinator.now());
    }

    private void summary(ThrottledBatchState b, long now) {
        if (!b.hasPendingWindow) return;
        Map<String, Object> fields = table.fields();
        fields.put("windowSec", (now - b.windowStartedNanos) / 1e9);
        fields.put("commitCount", b.aggregatedCount);
        fields.put("totalDurationMs", b.totalDurationMs);
        fields.put("maxDurationMs", b.maxDurationMs);
        fields.put("totalFilesAdded", b.filesAdded);
        fields.put("totalDeltaRecords", b.deltaRecords);
        table.emit(EventType.COMMIT_SUMMARY, fields);
    }
}
