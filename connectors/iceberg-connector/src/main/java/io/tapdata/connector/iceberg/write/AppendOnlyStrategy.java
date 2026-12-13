package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.schema.OperationMarkerColumn;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.WriteResult;

import java.io.IOException;
import java.util.Objects;

/**
 * Append-only write strategy used for:
 * <ul>
 *   <li>All stages on format version 1 tables (stamps {@code _tapdata_op} and optional {@code _tapdata_op_ts})</li>
 *   <li>{@link SyncStage#INITIAL_SYNC} on format version 2/3 tables (pure append without delete files)</li>
 * </ul>
 */
public final class AppendOnlyStrategy implements WriteStrategy {

    private final TableHandle tableHandle;
    private final boolean v1Mode;
    private final long commitSeq;
    private final IcebergWriteOptions options;
    private final RecordAppendTaskWriter writer;
    private long pendingRecords = 0L;

    public AppendOnlyStrategy(
            TableHandle tableHandle,
            String commitUser,
            long commitSeq,
            IcebergWriteOptions options) {
        this.tableHandle = Objects.requireNonNull(tableHandle, "tableHandle");
        this.v1Mode = tableHandle.formatVersion() == 1;
        this.commitSeq = commitSeq;
        this.options = Objects.requireNonNull(options, "options");
        this.writer = new RecordAppendTaskWriter(tableHandle, commitUser, commitSeq, options);
    }

    @Override
    public void write(WriteEnvelope envelope) throws IOException {
        Objects.requireNonNull(envelope, "envelope");
        Record row = Objects.requireNonNull(envelope.getRow(), "AppendOnlyStrategy requires non-null row");
        if (v1Mode) {
            row.setField(options.getV1OperationField(), envelope.getOp().code());
            if (options.isV1OperationOrderEnabled()) {
                long orderSeq = OperationMarkerColumn.encodeOrderSeq(commitSeq, pendingRecords);
                row.setField(options.getV1OperationOrderField(), orderSeq);
            }
        }
        writer.write(row);
        pendingRecords++;
    }

    @Override
    public WriteResult complete() throws IOException {
        return writer.complete();
    }

    @Override
    public void abort() throws IOException {
        writer.abort();
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }

    @Override
    public long pendingRecords() {
        return pendingRecords;
    }

    @Override
    public long commitSeq() {
        return commitSeq;
    }

    @Override
    public boolean requiresRollBeforeNextWrite() {
        return v1Mode
                && options.isV1OperationOrderEnabled()
                && pendingRecords >= OperationMarkerColumn.MAX_ROWS_PER_COMMIT;
    }
}
