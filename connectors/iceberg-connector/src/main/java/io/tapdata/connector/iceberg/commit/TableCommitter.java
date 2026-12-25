package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.table.TableHandle;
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

import java.util.Map;
import java.util.Objects;

/**
 * Executes planned Iceberg {@link SnapshotUpdate} commits, maps exceptions to {@link CommitOutcome},
 * recovers per-table starting sequence numbers (R2), and cleans up uncommitted pending files (R3).
 */
public class TableCommitter {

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
            Snapshot current = tableHandle.table().currentSnapshot();
            long snapshotId = current != null ? current.snapshotId() : -1L;
            return CommitOutcome.committed(snapshotId);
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
    }

    /**
     * R2 recovery: scans the snapshot parent chain for the latest snapshot written by this
     * {@code commitUser} (translated from Flink {@code SinkUtil.getMaxCommittedCheckpointId} L83-104)
     * and returns {@code max(seqFromState, maxCommittedSeq + 1)}.
     */
    public long recover(TableHandle tableHandle, long seqFromState) {
        long base = Math.max(1L, seqFromState);
        Table table = tableHandle.table();
        table.refresh();
        Snapshot snapshot = table.currentSnapshot();
        long maxCommittedSeq = 0L;
        while (snapshot != null) {
            Map<String, String> summary = snapshot.summary();
            if (summary != null && commitUser.equals(summary.get(CommitPlanner.PROP_JOB_ID))) {
                String seqStr = summary.get(CommitPlanner.PROP_COMMIT_SEQ);
                if (seqStr != null) {
                    try {
                        maxCommittedSeq = Long.parseLong(seqStr.trim());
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
                    break;
                }
            }
            Long parentId = snapshot.parentId();
            snapshot = parentId != null ? table.snapshot(parentId) : null;
        }
        return Math.max(base, maxCommittedSeq + 1L);
    }

    /**
     * R3 recovery: cleans up uncommitted files recorded in {@code pending} without listing storage.
     *
     * <ul>
     *   <li>If {@code pending.seq < startingSeq}, the commit ALREADY succeeded in Iceberg → do NOT
     *       delete files; return 0 so caller clears {@code pending}.</li>
     *   <li>If {@code pending.seq >= startingSeq}, the commit did NOT succeed → delete each file
     *       via {@code table.io().deleteFile(path)} (ignoring missing files) and return removed count.</li>
     * </ul>
     */
    public int cleanupPending(
            TableHandle tableHandle, long startingSeq, PendingCommitFiles pending) {
        if (pending == null || pending.getFiles().isEmpty()) {
            return 0;
        }
        if (pending.getSeq() < startingSeq) {
            return 0;
        }
        int removed = 0;
        Table table = tableHandle.table();
        for (String path : pending.getFiles()) {
            try {
                table.io().deleteFile(path);
                removed++;
            } catch (NotFoundException ignored) {
                // Already deleted or never flushed to storage
            }
        }
        return removed;
    }
}
