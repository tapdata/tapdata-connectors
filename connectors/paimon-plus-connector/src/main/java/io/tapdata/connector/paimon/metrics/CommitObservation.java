package io.tapdata.connector.paimon.metrics;

import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;

import java.util.List;
import java.util.concurrent.TimeUnit;

/** One logical attempt, including all immediate and service-level filter calls. */
final class CommitObservation {
    final long generationId, identifier, nativeCallSeq, connectorDurationMs, kernelRetryCount;
    final CommitTrigger trigger;
    final int nativeCommitCalls, connectorRetryCount;
    final NativeCommitStatus nativeCommitStatus;
    final StateSaveStatus stateSaveStatus;
    final LogicalCommitStatus logicalCommitStatus;
    final boolean kernelReportFresh,
            compactIndexFilesPresent,
            nativeConfirmed,
            kernelRetryProven,
            compactionPayloadProven;
    final CommitMetricSnapshot kernelSnapshot;
    final FailureStage failureStage;
    final String errorType;

    CommitObservation(Attempt a, long now, Throwable error) {
        generationId = a.table.scope.id.generationId();
        identifier = a.identifier;
        nativeCallSeq = a.seq;
        trigger = a.trigger;
        nativeCommitCalls = a.calls;
        connectorRetryCount = a.retries;
        nativeCommitStatus = a.status;
        stateSaveStatus = a.save;
        // Native commit and state persistence can both succeed before publication fails.
        if (a.save == StateSaveStatus.SUCCEEDED && error == null) {
            logicalCommitStatus = LogicalCommitStatus.CONFIRMED;
            failureStage = null;
        } else {
            logicalCommitStatus =
                    a.save == StateSaveStatus.FAILED
                            ? LogicalCommitStatus.STATE_SAVE_FAILED
                            : LogicalCommitStatus.FAILED_OR_UNKNOWN;
            failureStage = a.save == StateSaveStatus.SUCCEEDED ? FailureStage.CONFIRM : a.stage;
        }
        connectorDurationMs = TimeUnit.NANOSECONDS.toMillis(now - a.start);
        kernelReportFresh =
                a.calls > 0
                        && a.after > a.before
                        && nativeCommitStatus != NativeCommitStatus.FILTER_ALREADY_COMMITTED;
        nativeConfirmed =
                a.status == NativeCommitStatus.DIRECT_CONFIRMED
                        || a.status == NativeCommitStatus.FILTER_RECOMMITTED;
        compactIndexFilesPresent = a.index;
        kernelSnapshot = a.snapshot;
        kernelRetryProven = nativeConfirmed && kernelReportFresh && kernelSnapshot != null;
        kernelRetryCount =
                kernelRetryProven
                        ? Math.max(0L, kernelSnapshot.attempts - kernelSnapshot.generatedSnapshots)
                        : -1L;
        compactionPayloadProven =
                nativeConfirmed
                        && kernelReportFresh
                        && (a.index || (kernelSnapshot != null && kernelSnapshot.hasCompaction()));
        errorType = error == null ? "Unknown" : error.getClass().getSimpleName();
    }

    static boolean hasCompactIndex(List<CommitMessage> messages) {
        for (CommitMessage msg : messages) {
            if (!(msg instanceof CommitMessageImpl)) continue;
            CommitMessageImpl impl = (CommitMessageImpl) msg;
            if (!impl.compactIncrement().newIndexFiles().isEmpty()
                    || !impl.compactIncrement().deletedIndexFiles().isEmpty()) return true;
        }
        return false;
    }

    /** Confined to the existing per-table commit critical section. Never retain native messages. */
    static final class Attempt {
        final PaimonTableMetricsCollector table;
        final CommitTrigger trigger;
        final long start;
        long before, after, seq, identifier = -1;
        CommitMetricSnapshot snapshot;
        Throwable publicationFailure;
        int calls, retries;
        boolean index;
        NativeCommitStatus status = NativeCommitStatus.UNKNOWN_OR_FAILED;
        StateSaveStatus save = StateSaveStatus.NOT_ATTEMPTED;
        FailureStage stage = FailureStage.PREPARE;

        Attempt(PaimonTableMetricsCollector table, CommitTrigger trigger) {
            this.table = table;
            this.trigger = trigger;
            start = table.coordinator.now();
        }

        void calling(long id, long callSeq, boolean filter, List<CommitMessage> messages) {
            identifier = id;
            seq = callSeq;
            calls++;
            if (filter) retries++;
            stage = filter ? FailureStage.CONFIRM : FailureStage.COMMIT;
            status = NativeCommitStatus.UNKNOWN_OR_FAILED;
            save = StateSaveStatus.NOT_ATTEMPTED;
            snapshot = null;
            publicationFailure = null;
            index =
                    MetricsGuard.get(
                            table.coordinator.stats.metricsInternalErrors,
                            () -> hasCompactIndex(messages),
                            false);
            before = table.scope.kernelCommitReportSeq.get();
            after = before;
        }

        void confirmed(NativeCommitStatus result) {
            status = result;
            stage = FailureStage.STATE_SAVE;
            // Pin the report before state persistence or publication can run a different callback.
            if ((result == NativeCommitStatus.DIRECT_CONFIRMED
                            || result == NativeCommitStatus.FILTER_RECOMMITTED)
                    && after > before) {
                snapshot =
                        MetricsGuard.get(
                                table.coordinator.stats.metricsInternalErrors,
                                () -> new CommitMetricSnapshot(table.scope, after),
                                null);
            }
        }
    }
}
