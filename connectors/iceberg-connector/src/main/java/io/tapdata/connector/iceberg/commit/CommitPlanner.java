package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.WriteResult;

import java.util.Objects;

/**
 * Plans an Iceberg {@link SnapshotUpdate} from a {@link CommitUnit} without executing {@code commit()}.
 *
 * <p>Direct translation of Flink {@code IcebergFilesCommitter.commitDeltaTxn()}:
 * <ul>
 *   <li>No delete files → {@link Table#newAppend()} with {@link AppendFiles#appendFile(DataFile)}</li>
 *   <li>With delete files → {@link Table#newRowDelta()} with {@link RowDelta#addRows} & {@link RowDelta#addDeletes}</li>
 *   <li>Never invokes {@code validate*} methods (equality deletes apply to older sequence numbers;
 *       position deletes only reference data files added in the same commit).</li>
 * </ul>
 */
public class CommitPlanner {

    public static final String PROP_JOB_ID = "tapdata.job-id";
    public static final String PROP_COMMIT_SEQ = "tapdata.commit-seq";
    public static final String PROP_SOURCE_OFFSET = "tapdata.source-offset";

    private final String commitUser;

    public CommitPlanner(String commitUser) {
        if (commitUser == null || commitUser.trim().isEmpty()) {
            throw new IllegalArgumentException("commitUser must not be blank");
        }
        this.commitUser = commitUser;
    }

    public SnapshotUpdate<?> plan(TableHandle tableHandle, CommitUnit unit) {
        Objects.requireNonNull(tableHandle, "tableHandle");
        Objects.requireNonNull(unit, "unit");
        WriteResult files = unit.getFiles();
        if (!unit.hasFiles()) {
            throw new IllegalArgumentException("CommitUnit has no data or delete files");
        }

        Table table = tableHandle.table();
        SnapshotUpdate<?> update;
        if (files.deleteFiles().length == 0) {
            AppendFiles append = table.newAppend();
            for (DataFile dataFile : files.dataFiles()) {
                append.appendFile(dataFile);
            }
            update = append;
        } else {
            RowDelta rowDelta = table.newRowDelta();
            for (DataFile dataFile : files.dataFiles()) {
                rowDelta.addRows(dataFile);
            }
            for (DeleteFile deleteFile : files.deleteFiles()) {
                rowDelta.addDeletes(deleteFile);
            }
            update = rowDelta;
        }

        update.set(PROP_JOB_ID, commitUser);
        update.set(PROP_COMMIT_SEQ, Long.toString(unit.getSeq()));
        if (unit.getLastOffsetText() != null && !unit.getLastOffsetText().isEmpty()) {
            update.set(PROP_SOURCE_OFFSET, unit.getLastOffsetText());
        }
        return update;
    }
}
