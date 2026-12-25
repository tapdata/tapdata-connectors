package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.metrics.PaimonMetricsRegistry.TableMetricScope;

/** Read only by the committing thread, after the native report sequence advanced. */
final class CommitMetricSnapshot {
    final long reportSequence,
            kernelLastDurationMs,
            commitDurationP95Ms,
            attempts,
            generatedSnapshots;
    final long partitionsWritten,
            bucketsWritten,
            filesAdded,
            filesDeleted,
            filesAppended,
            deltaRecordsAppended;
    final long changelogFilesAppended,
            changelogRecordsAppended,
            filesCommitCompacted,
            deltaRecordsCompacted;
    final long changelogFilesCommitCompacted,
            changelogRecordsCommitCompacted,
            compactionInputBytes,
            compactionOutputBytes;

    CommitMetricSnapshot(TableMetricScope scope, long sequence) {
        reportSequence = sequence;
        commitDurationP95Ms = scope.commitLatency().windowP95Millis();
        kernelLastDurationMs = read(scope, "lastCommitDuration");
        attempts = read(scope, "lastCommitAttempts");
        generatedSnapshots = read(scope, "lastGeneratedSnapshots");
        partitionsWritten = read(scope, "lastPartitionsWritten");
        bucketsWritten = read(scope, "lastBucketsWritten");
        filesAdded = read(scope, "lastTableFilesAdded");
        filesDeleted = read(scope, "lastTableFilesDeleted");
        filesAppended = read(scope, "lastTableFilesAppended");
        deltaRecordsAppended = read(scope, "lastDeltaRecordsAppended");
        changelogFilesAppended = read(scope, "lastChangelogFilesAppended");
        changelogRecordsAppended = read(scope, "lastChangelogRecordsAppended");
        filesCommitCompacted = read(scope, "lastTableFilesCommitCompacted");
        deltaRecordsCompacted = read(scope, "lastDeltaRecordsCommitCompacted");
        changelogFilesCommitCompacted = read(scope, "lastChangelogFileCommitCompacted");
        changelogRecordsCommitCompacted = read(scope, "lastChangelogRecordsCommitCompacted");
        compactionInputBytes = read(scope, "lastCompactionInputFileSize");
        compactionOutputBytes = read(scope, "lastCompactionOutputFileSize");
    }

    private static long read(TableMetricScope scope, String name) {
        long value = scope.sample("commit", name).longValue();
        if (value < 0) throw new IllegalStateException("Unavailable commit gauge " + name);
        return value;
    }

    boolean hasCompaction() {
        return filesCommitCompacted > 0
                || deltaRecordsCompacted > 0
                || changelogFilesCommitCompacted > 0
                || changelogRecordsCommitCompacted > 0
                || compactionInputBytes > 0
                || compactionOutputBytes > 0;
    }
}
