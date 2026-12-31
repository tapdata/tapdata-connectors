package io.tapdata.connector.paimon.write.bucket;
import io.tapdata.connector.paimon.util.PaimonFailures;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;

import io.tapdata.connector.paimon.exception.PaimonFatalWriteException;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableWrite;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Final lifecycle template shared by all concrete bucket-mode strategies. */
public abstract class AbstractPaimonBucketWriterStrategy implements PaimonBucketWriterStrategy {

    protected final io.tapdata.connector.paimon.service.PaimonStopResources.Scope stopScope;
    protected final String tableKey;
    protected final FileStoreTable table;
    private final String commitUser;
    protected final StreamTableWrite delegate;
    private final PaimonWriteSemanticContract writeSemanticContract;

    private final BucketMode expectedMode;
    private final Map<String, Integer> requiredRoutingFieldIndexes;
    private boolean closed;
    private boolean modeClosed, delegateClosed;

    AbstractPaimonBucketWriterStrategy(
            PaimonBucketWriterStrategyContext context,
            BucketMode expectedMode,
            Collection<String> requiredTargetFields) {
        Objects.requireNonNull(context, "context");
        this.stopScope = context.stopScope();
        this.tableKey = context.tableKey();
        this.table = context.table();
        this.commitUser = context.commitUser();
        this.delegate = context.writer();
        this.writeSemanticContract = context.writeSemanticContract();
        this.expectedMode = Objects.requireNonNull(expectedMode, "expectedMode");
        if (table.bucketMode() != expectedMode) {
            throw new IllegalArgumentException(
                    "Paimon bucket strategy mode mismatch for "
                            + tableKey
                            + ": expected "
                            + expectedMode
                            + " but table uses "
                            + table.bucketMode());
        }
        LinkedHashSet<String> fields = new LinkedHashSet<>();
        for (String field : Objects.requireNonNull(requiredTargetFields, "requiredTargetFields")) {
            fields.add(Objects.requireNonNull(field, "requiredRoutingField"));
        }
        if (fields.isEmpty()) {
            this.requiredRoutingFieldIndexes = Collections.emptyMap();
        } else {
            List<String> targetFieldNames = table.rowType().getFieldNames();
            LinkedHashMap<String, Integer> indexes = new LinkedHashMap<>();
            for (String field : fields) {
                int index = targetFieldNames.indexOf(field);
                if (index < 0) {
                    throw new PaimonFatalWriteException(
                            "Paimon routing field '"
                                    + field
                                    + "' is absent from target row type for "
                                    + tableKey);
                }
                indexes.put(field, index);
            }
            this.requiredRoutingFieldIndexes = Collections.unmodifiableMap(indexes);
        }
    }

    @Override
    public final BucketMode bucketMode() {
        return expectedMode;
    }

    @Override
    public final boolean requiresCompactionForCommit() {
        // CoreOptions#needLookup covers deletion vectors, FIRST_ROW, lookup changelog and force-lookup:
        // batch reads then skip level 0 (CoreOptions#batchScanSkipLevel0), and ForceUpLevel0Compaction
        // decides on its own when level 0 is promoted. A FULL_COMPACTION changelog is likewise only
        // produced by compaction. Append-only tables read level 0.
        //
        // Excluded: POSTPONE tables become readable through bucket assignment, which this connector
        // does not run (PostponeBucketWriter#compact is a no-op); write-only tables have no local
        // compaction (NoopCompactManager) and rely on an external compaction job.
        return !table.primaryKeys().isEmpty()
                && table.bucketMode() != org.apache.paimon.table.BucketMode.POSTPONE_MODE
                && !table.coreOptions().writeOnly()
                && (table.coreOptions().needLookup()
                        || table.coreOptions().changelogProducer()
                                == org.apache.paimon.CoreOptions.ChangelogProducer.FULL_COMPACTION);
    }

    @Override
    public final boolean compactionResultPublished(long commitIdentifier) throws Exception {
        // Paimon 1.3.2 publishes APPEND and COMPACT of one envelope as two snapshots that share the
        // commit identifier (FileStoreCommitImpl#commit). The identifier is only unique per commit
        // user, so a snapshot of an earlier task with the same identifier must not count.
        java.util.Iterator<org.apache.paimon.Snapshot> snapshots = table.snapshotManager().snapshots();
        while (snapshots.hasNext()) {
            org.apache.paimon.Snapshot snapshot = snapshots.next();
            if (snapshot.commitIdentifier() == commitIdentifier
                    && snapshot.commitKind() == org.apache.paimon.Snapshot.CommitKind.COMPACT
                    && commitUser.equals(snapshot.commitUser())) {
                return true;
            }
        }
        return false;
    }

    @Override
    public final PaimonWriteSemanticContract writeSemanticContract() {
        return writeSemanticContract;
    }

    @Override
    public final void validateRoutingRow(InternalRow row, String operation) {
        Objects.requireNonNull(row, "row");
        Objects.requireNonNull(operation, "operation");
        for (Map.Entry<String, Integer> field : requiredRoutingFieldIndexes.entrySet()) {
            if (row.isNullAt(field.getValue())) {
                throw new PaimonFatalWriteException(
                        "Missing non-null Paimon routing field '"
                                + field.getKey()
                                + "' for "
                                + operation
                                + " on dynamic-bucket table "
                                + tableKey);
            }
        }
    }

    @Override
    public final void write(InternalRow row) throws Exception {
        ensureOpen();
        doWrite(Objects.requireNonNull(row, "row"));
    }

    protected abstract void doWrite(InternalRow row) throws Exception;

    @Override
    public final List<CommitMessage> prepareCommit(long commitIdentifier) throws Exception {
        return prepareCommit(false, commitIdentifier);
    }

    @Override
    public final List<CommitMessage> prepareFinalCommit(long commitIdentifier) throws Exception {
        return prepareCommit(true, commitIdentifier);
    }

    private List<CommitMessage> prepareCommit(boolean waitCompaction, long commitIdentifier) throws Exception {
        ensureOpen();
        stopScope.run("prepare bucket assignment", () -> beforePrepareCommit(commitIdentifier));
        // Paimon 1.3.2 prepareCommit(true) 会 flush、等待并消费结果，flush 自身还可能调度
        // Compaction，调用前不能 shutdown executor。普通提交保留 false；不能绕过模式钩子。
        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/mergetree/MergeTreeWriter.java#L252
        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/append/AppendOnlyWriter.java#L221
        return stopScope.call("native prepareCommit", () -> delegate.prepareCommit(waitCompaction, commitIdentifier));
    }

    protected void beforePrepareCommit(long commitIdentifier) throws Exception {
        // Most modes have no independent state to prepare.
    }

    @Override
    public final synchronized void close() throws Exception {
        if (modeClosed && delegateClosed) {
            return;
        }
        closed = true;

        Throwable failure = null;
        try {
            if (!modeClosed) {
                stopScope.run("close bucket runtime", this::closeModeResources);
                modeClosed = true;
            }
        } catch (Exception | Error e) {
            failure = e;
        }
        try {
            if (!delegateClosed) {
                stopScope.run("close native table writer", delegate::close);
                delegateClosed = true;
            }
        } catch (Exception | Error e) {
            if (failure == null) {
                failure = e;
            } else if (failure != e) {
                PaimonFailures.append(failure, e);
            }
        }
        if (failure != null) {
            if (failure instanceof Error) { throw (Error) failure; }
            throw (Exception) failure;
        }
    }

    protected void closeModeResources() throws Exception {
        // Most modes do not own a separate closeable runtime.
    }

    private void ensureOpen() {
        stopScope.check("bucket strategy access");
        if (closed) {
            throw new IllegalStateException("Paimon bucket writer strategy is closed: " + tableKey);
        }
    }
}
