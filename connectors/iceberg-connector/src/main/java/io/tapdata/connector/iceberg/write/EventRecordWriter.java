package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.commit.OffsetReplayFilter;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.record.RowMapper;
import io.tapdata.connector.iceberg.schema.WriteAdmissionValidator;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;

import java.io.IOException;
import java.util.Map;
import java.util.Set;

/**
 * Converts Tapdata record events of one batch into {@link WriteEnvelope}s for the table's
 * {@link WriteStrategy}. One instance serves one (table, stage, primary key) combination.
 */
public final class EventRecordWriter {

    /** Outcome of {@link #writeCdc} for a single event. */
    public enum CdcResult {
        WRITTEN,
        REPLAY_SKIPPED,
        ROLL_REQUIRED
    }

    public static final class Counts {
        public int written;
        public int inserted;
        public int updated;
        public int deleted;
    }

    private final RowMapper rowMapper = new RowMapper();
    private final TableHandle tableHandle;
    private final boolean rowLevelUpsert;
    private final Schema deleteSchema;
    private final Set<String> v1SysCols;
    private Record pendingInsert;

    public EventRecordWriter(
            TableHandle tableHandle,
            boolean rowLevelUpsert,
            Schema deleteSchema,
            Set<String> v1SysCols) {
        this.tableHandle = tableHandle;
        this.rowLevelUpsert = rowLevelUpsert;
        this.deleteSchema = deleteSchema;
        this.v1SysCols = v1SysCols;
    }

    /** Appends the {@code after} image of an INITIAL_SYNC event. */
    public void writeInitial(TapRecordEvent event, WriteStrategy strategy, Counts counts)
            throws IOException {
        Map<String, Object> after;
        if (event instanceof TapInsertRecordEvent) {
            after = ((TapInsertRecordEvent) event).getAfter();
        } else if (event instanceof TapUpdateRecordEvent) {
            after = ((TapUpdateRecordEvent) event).getAfter();
        } else {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Unsupported event type in INITIAL_SYNC: " + event.getClass().getSimpleName());
        }
        strategy.write(WriteEnvelope.insert(rowMapper.toRecord(tableHandle, after, v1SysCols), null));
        counts.written++;
        counts.inserted++;
    }

    /**
     * Writes one CDC event. A V1 primary-key change whose delete filled the current commit returns
     * {@link CdcResult#ROLL_REQUIRED}; the caller must commit and then invoke {@link #writePendingInsert}.
     */
    public CdcResult writeCdc(
            TapRecordEvent event,
            WriteStrategy strategy,
            Set<String> primaryKeyNames,
            OffsetReplayFilter replayFilter,
            Counts counts)
            throws IOException {
        if (rowLevelUpsert) {
            writeCdcV2V3(event, strategy, primaryKeyNames, counts);
            return CdcResult.WRITTEN;
        }
        Map<String, Object> info = event.getInfo();
        String lane =
                WriteAdmissionValidator.extractFirstSourceLane(
                        info.get(TapCallbackOffset.KEY_NODE_IDS));
        Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
        if (replayFilter != null && replayFilter.alreadyCommitted(lane, streamOffset)) {
            return CdcResult.REPLAY_SKIPPED;
        }
        if (event instanceof TapInsertRecordEvent) {
            Record row =
                    rowMapper.toRecord(
                            tableHandle, ((TapInsertRecordEvent) event).getAfter(), v1SysCols);
            strategy.write(WriteEnvelope.insert(row, null));
            counts.inserted++;
        } else if (event instanceof TapUpdateRecordEvent) {
            TapUpdateRecordEvent upd = (TapUpdateRecordEvent) event;
            Map<String, Object> before = upd.getBefore();
            Map<String, Object> after = upd.getAfter();
            if (rowMapper.isPrimaryKeyChanged(tableHandle, primaryKeyNames, before, after)) {
                Record deleteRow = rowMapper.toRecord(tableHandle, before, v1SysCols);
                strategy.write(WriteEnvelope.delete(deleteRow, null));
                Record insertRow = rowMapper.toRecord(tableHandle, after, v1SysCols);
                if (strategy.requiresRollBeforeNextWrite()) {
                    pendingInsert = insertRow;
                    return CdcResult.ROLL_REQUIRED;
                }
                strategy.write(WriteEnvelope.insert(insertRow, null));
            } else {
                Record updateRow = rowMapper.toRecord(tableHandle, after, v1SysCols);
                strategy.write(WriteEnvelope.update(updateRow, null));
            }
            counts.updated++;
        } else if (event instanceof TapDeleteRecordEvent) {
            Record deleteRow =
                    rowMapper.toRecord(
                            tableHandle, ((TapDeleteRecordEvent) event).getBefore(), v1SysCols);
            strategy.write(WriteEnvelope.delete(deleteRow, null));
            counts.deleted++;
        }
        counts.written++;
        return CdcResult.WRITTEN;
    }

    /** Completes a V1 primary-key change split across two commits. */
    public void writePendingInsert(WriteStrategy strategy, Counts counts) throws IOException {
        if (pendingInsert == null) {
            throw new IllegalStateException("No pending V1 primary-key insert");
        }
        Record row = pendingInsert;
        pendingInsert = null;
        strategy.write(WriteEnvelope.insert(row, null));
        counts.updated++;
        counts.written++;
    }

    private void writeCdcV2V3(
            TapRecordEvent event,
            WriteStrategy strategy,
            Set<String> primaryKeyNames,
            Counts counts)
            throws IOException {
        if (event instanceof TapInsertRecordEvent) {
            Map<String, Object> after = ((TapInsertRecordEvent) event).getAfter();
            strategy.write(
                    WriteEnvelope.insert(
                            rowMapper.toRecord(tableHandle, after, v1SysCols),
                            rowMapper.toKeyRecord(tableHandle, deleteSchema, after)));
            counts.inserted++;
        } else if (event instanceof TapUpdateRecordEvent) {
            TapUpdateRecordEvent upd = (TapUpdateRecordEvent) event;
            Map<String, Object> before = upd.getBefore();
            Map<String, Object> after = upd.getAfter();
            if (rowMapper.isPrimaryKeyChanged(tableHandle, primaryKeyNames, before, after)) {
                strategy.write(
                        WriteEnvelope.delete(
                                null, rowMapper.toKeyRecord(tableHandle, deleteSchema, before)));
                strategy.write(
                        WriteEnvelope.insert(
                                rowMapper.toRecord(tableHandle, after, v1SysCols),
                                rowMapper.toKeyRecord(tableHandle, deleteSchema, after)));
            } else {
                strategy.write(
                        WriteEnvelope.update(
                                rowMapper.toRecord(tableHandle, after, v1SysCols),
                                rowMapper.toKeyRecord(tableHandle, deleteSchema, after)));
            }
            counts.updated++;
        } else if (event instanceof TapDeleteRecordEvent) {
            strategy.write(
                    WriteEnvelope.delete(
                            null,
                            rowMapper.toKeyRecord(
                                    tableHandle,
                                    deleteSchema,
                                    ((TapDeleteRecordEvent) event).getBefore())));
            counts.deleted++;
        }
        counts.written++;
    }
}
