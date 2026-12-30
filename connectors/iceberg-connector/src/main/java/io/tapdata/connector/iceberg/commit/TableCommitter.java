package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Executes planned Iceberg {@link SnapshotUpdate} commits, maps exceptions to {@link CommitOutcome},
 * recovers per-table starting sequence numbers (R2), and cleans up uncommitted pending files (R3).
 */
public class TableCommitter {

    public static final class RecoveryResult {
        private final long startingSeq;
        private final boolean historyComplete;

        public RecoveryResult(long startingSeq, boolean historyComplete) {
            this.startingSeq = startingSeq;
            this.historyComplete = historyComplete;
        }

        public long getStartingSeq() {
            return startingSeq;
        }

        public boolean isHistoryComplete() {
            return historyComplete;
        }
    }

    public static final class PendingCleanupResult {
        private final long resolvedStartingSeq;
        private final int removedFiles;

        public PendingCleanupResult(long resolvedStartingSeq, int removedFiles) {
            this.resolvedStartingSeq = resolvedStartingSeq;
            this.removedFiles = removedFiles;
        }

        public long getResolvedStartingSeq() {
            return resolvedStartingSeq;
        }

        public int getRemovedFiles() {
            return removedFiles;
        }
    }

    private final CommitPlanner planner;
    private final String commitUser;

    public TableCommitter(CommitPlanner planner, String commitUser) {
        this.planner = Objects.requireNonNull(planner, "planner");
        this.commitUser = Objects.requireNonNull(commitUser, "commitUser");
    }

    public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
        try {
            SnapshotUpdate<?> op = planner.plan(tableHandle, unit);
            op.commit();
        } catch (CommitStateUnknownException e) {
            return CommitOutcome.outcomeUnknown(e);
        } catch (CommitFailedException
                | ValidationException
                | AlreadyExistsException
                | NoSuchTableException
                | RuntimeIOException e) {
            return CommitOutcome.failed(e);
        } catch (RuntimeException e) {
            return CommitOutcome.failed(e);
        }

        // Once op.commit() returns normally, the snapshot is durably committed in the catalog.
        // Do not let an auxiliary currentSnapshot() metadata refresh failure downgrade COMMITTED
        // into FAILED (which would trigger file deletion of committed data/delete files).
        long snapshotId = -1L;
        try {
            Snapshot current = tableHandle.table().currentSnapshot();
            if (current != null) {
                snapshotId = current.snapshotId();
            }
        } catch (RuntimeException ignored) {
            // Keep snapshotId = -1L while preserving the COMMITTED outcome.
        }
        return CommitOutcome.committed(snapshotId);
    }

    /**
     * R2 recovery: scans the snapshot parent chain for the latest snapshot written by this
     * {@code commitUser} (translated from Flink {@code SinkUtil.getMaxCommittedCheckpointId} L83-104)
     * and returns {@code max(seqFromState, maxCommittedSeq + 1)}.
     */
    public long recover(TableHandle tableHandle, long seqFromState) {
        return recoverWithHistory(tableHandle, seqFromState).getStartingSeq();
    }

    /**
     * R2 recovery with parent-chain completeness tracking. {@code historyComplete} is {@code false}
     * if the active snapshot parent chain breaks at an expired parent ({@code parentId != null} but
     * {@code table.snapshot(parentId) == null}) before reaching any snapshot committed by this
     * {@code commitUser}.
     */
    public RecoveryResult recoverWithHistory(TableHandle tableHandle, long seqFromState) {
        long base = Math.max(1L, seqFromState);
        Table table = tableHandle.table();
        table.refresh();

        long maxCommittedSeq = 0L;
        boolean historyComplete = true;
        Snapshot snapshot = table.currentSnapshot();
        while (snapshot != null) {
            Long seq = extractJobCommitSeq(tableHandle, snapshot);
            if (seq != null) {
                maxCommittedSeq = Math.max(maxCommittedSeq, seq);
                break;
            }
            Long parentId = snapshot.parentId();
            if (parentId == null) {
                break;
            }
            Snapshot parent = table.snapshot(parentId);
            if (parent == null) {
                historyComplete = false;
                break;
            }
            snapshot = parent;
        }

        // Also check any other retained snapshots (e.g. branches/tags) in memory so we never
        // miss a higher sequence number still present in table metadata.
        for (Snapshot retained : table.snapshots()) {
            Long seq = extractJobCommitSeq(tableHandle, retained);
            if (seq != null) {
                maxCommittedSeq = Math.max(maxCommittedSeq, seq);
            }
        }

        return new RecoveryResult(Math.max(base, maxCommittedSeq + 1L), historyComplete);
    }

    /**
     * R3 recovery: cleans up uncommitted files recorded in {@code pending} without listing storage,
     * preserving files whenever the snapshot history is truncated or any file is still referenced
     * by a retained snapshot.
     */
    public int cleanupPending(
            TableHandle tableHandle, long startingSeq, PendingCommitFiles pending) {
        if (pending == null || pending.getFiles().isEmpty() || pending.getSeq() < startingSeq) {
            return 0;
        }
        tableHandle.table().refresh();
        boolean historyComplete = isActiveLineageComplete(tableHandle);
        return resolvePending(
                        tableHandle,
                        new RecoveryResult(startingSeq, historyComplete),
                        pending)
                .getRemovedFiles();
    }

    /**
     * Resolves {@code pending} files against {@code recovery}:
     *
     * <ul>
     *   <li>If {@code pending.seq < startingSeq}, the commit already succeeded → retain files.</li>
     *   <li>If {@code pending.seq >= startingSeq} and either {@code !recovery.isHistoryComplete()}
     *       (snapshot expiration truncated the parent chain) or any file in {@code pending} is
     *       referenced by a retained snapshot's manifests → conservatively retain all files and
     *       advance {@code startingSeq} to at least {@code pending.seq + 1}.</li>
     *   <li>Otherwise, the commit definitely did not land in Iceberg → delete uncommitted files.</li>
     * </ul>
     */
    public PendingCleanupResult resolvePending(
            TableHandle tableHandle, RecoveryResult recovery, PendingCommitFiles pending) {
        long startingSeq = recovery.getStartingSeq();
        if (pending == null || pending.getFiles().isEmpty()) {
            return new PendingCleanupResult(startingSeq, 0);
        }
        if (pending.getSeq() < startingSeq) {
            return new PendingCleanupResult(startingSeq, 0);
        }
        Table table = tableHandle.table();
        if (!recovery.isHistoryComplete()
                || isAnyFileReferencedByRetainedSnapshots(table, pending)) {
            long safeNextSeq = Math.max(startingSeq, pending.getSeq() + 1L);
            return new PendingCleanupResult(safeNextSeq, 0);
        }

        int removed = 0;
        for (String path : pending.getFiles()) {
            try {
                table.io().deleteFile(path);
                removed++;
            } catch (NotFoundException ignored) {
                // Already deleted or never flushed to storage
            }
        }
        return new PendingCleanupResult(startingSeq, removed);
    }

    private Long extractJobCommitSeq(TableHandle tableHandle, Snapshot snapshot) {
        Map<String, String> summary = snapshot.summary();
        if (summary == null || !commitUser.equals(summary.get(CommitPlanner.PROP_JOB_ID))) {
            return null;
        }
        String seqStr = summary.get(CommitPlanner.PROP_COMMIT_SEQ);
        if (seqStr == null) {
            return null;
        }
        try {
            return Long.parseLong(seqStr.trim());
        } catch (NumberFormatException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Corrupted snapshot summary property '"
                            + CommitPlanner.PROP_COMMIT_SEQ
                            + "' on table "
                            + tableHandle.id()
                            + ": '"
                            + seqStr
                            + "'",
                    e);
        }
    }

    private boolean isActiveLineageComplete(TableHandle tableHandle) {
        Table table = tableHandle.table();
        Snapshot snapshot = table.currentSnapshot();
        while (snapshot != null) {
            if (extractJobCommitSeq(tableHandle, snapshot) != null) {
                return true;
            }
            Long parentId = snapshot.parentId();
            if (parentId == null) {
                return true;
            }
            Snapshot parent = table.snapshot(parentId);
            if (parent == null) {
                return false;
            }
            snapshot = parent;
        }
        return true;
    }

    private static boolean isAnyFileReferencedByRetainedSnapshots(
            Table table, PendingCommitFiles pending) {
        Set<String> candidates = new LinkedHashSet<>(pending.getFiles());
        if (candidates.isEmpty()) {
            return false;
        }
        try {
            for (Snapshot snapshot : table.snapshots()) {
                for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
                    try (ManifestReader<DataFile> reader =
                            ManifestFiles.read(manifest, table.io(), table.specs())) {
                        for (DataFile dataFile : reader) {
                            if (candidates.contains(dataFile.location())) {
                                return true;
                            }
                        }
                    }
                }
                for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
                    try (ManifestReader<DeleteFile> reader =
                            ManifestFiles.readDeleteManifest(
                                    manifest, table.io(), table.specs())) {
                        for (DeleteFile deleteFile : reader) {
                            if (candidates.contains(deleteFile.location())) {
                                return true;
                            }
                        }
                    }
                }
            }
            return false;
        } catch (IOException | RuntimeException e) {
            // If manifest inspection fails, conservatively assume files may be live.
            return true;
        }
    }
}
