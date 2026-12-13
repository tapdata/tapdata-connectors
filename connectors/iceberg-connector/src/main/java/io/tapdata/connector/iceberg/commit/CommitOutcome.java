package io.tapdata.connector.iceberg.commit;

import java.util.Objects;

public final class CommitOutcome {

    private final CommitStatus status;
    private final long snapshotId;
    private final Throwable cause;

    private CommitOutcome(CommitStatus status, long snapshotId, Throwable cause) {
        this.status = Objects.requireNonNull(status, "status");
        this.snapshotId = snapshotId;
        this.cause = cause;
    }

    public static CommitOutcome committed(long snapshotId) {
        return new CommitOutcome(CommitStatus.COMMITTED, snapshotId, null);
    }

    public static CommitOutcome failed(Throwable cause) {
        return new CommitOutcome(CommitStatus.FAILED, -1L, cause);
    }

    public static CommitOutcome outcomeUnknown(Throwable cause) {
        return new CommitOutcome(CommitStatus.OUTCOME_UNKNOWN, -1L, cause);
    }

    public CommitStatus getStatus() {
        return status;
    }

    public long getSnapshotId() {
        return snapshotId;
    }

    public Throwable getCause() {
        return cause;
    }
}
