package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.io.WriteResult;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Single-table micro-batch commit unit (Spec §4.7 & data-model.md).
 */
public final class CommitUnit {

    private final TableHandle table;
    private final long seq;
    private final WriteResult files;
    private final MicroBatchCoordinator.CommitTarget commitTarget;
    private final String lastOffsetText;
    private final CommitTrigger trigger;
    private final long recordCount;

    public CommitUnit(
            TableHandle table,
            long seq,
            WriteResult files,
            MicroBatchCoordinator.CommitTarget commitTarget,
            String lastOffsetText,
            CommitTrigger trigger,
            long recordCount) {
        this.table = Objects.requireNonNull(table, "table");
        this.seq = seq;
        this.files = Objects.requireNonNull(files, "files");
        this.commitTarget = commitTarget;
        this.lastOffsetText = lastOffsetText;
        this.trigger = Objects.requireNonNull(trigger, "trigger");
        this.recordCount = recordCount;
    }

    public TableHandle getTable() {
        return table;
    }

    public long getSeq() {
        return seq;
    }

    public WriteResult getFiles() {
        return files;
    }

    public MicroBatchCoordinator.CommitTarget getCommitTarget() {
        return commitTarget;
    }

    public String getLastOffsetText() {
        return lastOffsetText;
    }

    public CommitTrigger getTrigger() {
        return trigger;
    }

    public long getRecordCount() {
        return recordCount;
    }

    public boolean hasFiles() {
        return files.dataFiles().length > 0 || files.deleteFiles().length > 0;
    }

    public List<String> allFilePaths() {
        List<String> paths = new ArrayList<>(files.dataFiles().length + files.deleteFiles().length);
        for (DataFile df : files.dataFiles()) {
            paths.add(df.location());
        }
        for (DeleteFile df : files.deleteFiles()) {
            paths.add(df.location());
        }
        return paths;
    }

    public long totalFileBytes() {
        long bytes = 0L;
        for (DataFile df : files.dataFiles()) {
            bytes += df.fileSizeInBytes();
        }
        for (DeleteFile df : files.deleteFiles()) {
            bytes += df.fileSizeInBytes();
        }
        return bytes;
    }
}
