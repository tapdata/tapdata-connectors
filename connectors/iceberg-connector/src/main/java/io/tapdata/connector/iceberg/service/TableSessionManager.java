package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.commit.CommitCoordinator;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.CommitTrigger;
import io.tapdata.connector.iceberg.commit.CommitUnit;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.schema.OperationMarkerColumn;
import io.tapdata.connector.iceberg.schema.WriteAdmissionValidator;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.write.SyncStage;
import io.tapdata.connector.iceberg.write.WriteStrategy;
import io.tapdata.connector.iceberg.write.WriteStrategyFactory;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.WriteResult;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages per-table locks, open {@link WriteStrategy} handles, one-time recovery / V1 marker
 * checks, and single-table commit execution against {@link CommitCoordinator}.
 */
final class TableSessionManager {

    static final class OpenTableWriter {
        TableHandle tableHandle;
        SyncStage stage;
        WriteStrategy strategy;
        String lastOffsetText;
        final Map<String, Object> lastOffsetByLane = new LinkedHashMap<>();

        void recordOffset(TapRecordEvent event) {
            Map<String, Object> info = event.getInfo();
            if (info == null) {
                return;
            }
            Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
            if (streamOffset != null) {
                lastOffsetText = streamOffset.toString();
                String lane =
                        WriteAdmissionValidator.extractFirstSourceLane(
                                info.get(TapCallbackOffset.KEY_NODE_IDS));
                lastOffsetByLane.put(lane, streamOffset);
            }
        }
    }

    private final IcebergConfig config;
    private final MicroBatchCoordinator microBatchCoordinator;
    private final ConcurrentHashMap<String, Object> tableLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, OpenTableWriter> openWriters = new ConcurrentHashMap<>();
    private final Set<String> recoveredTables = ConcurrentHashMap.newKeySet();
    private final Set<String> verifiedV1MarkerTables = ConcurrentHashMap.newKeySet();

    private volatile CommitStateStore stateStore;
    private volatile CommitCoordinator commitCoordinator;

    TableSessionManager(IcebergConfig config, MicroBatchCoordinator microBatchCoordinator) {
        this.config = config;
        this.microBatchCoordinator = microBatchCoordinator;
    }

    void bindCommitter(CommitStateStore stateStore, CommitCoordinator commitCoordinator) {
        this.stateStore = stateStore;
        this.commitCoordinator = commitCoordinator;
    }

    Object lockFor(TableIdentifier id) {
        return tableLocks.computeIfAbsent(id.toString(), k -> new Object());
    }

    void ensureRecoveredLocked(TableHandle tableHandle) {
        String key = tableHandle.id().toString();
        if (recoveredTables.contains(key)) {
            return;
        }
        if (commitCoordinator != null) {
            commitCoordinator.recoverTable(tableHandle);
            tableHandle.refresh();
        }
        recoveredTables.add(key);
    }

    void ensureV1MarkerColumnsLocked(TableHandle tableHandle, String tableKey, TapTable tapTable) {
        if (tableHandle.formatVersion() != 1 || verifiedV1MarkerTables.contains(tableKey)) {
            return;
        }
        Set<String> sourceCols =
                tapTable.getNameFieldMap() == null
                        ? Collections.emptySet()
                        : tapTable.getNameFieldMap().keySet();
        OperationMarkerColumn.ensureOnV1Table(tableHandle, sourceCols, config.getWriteOptions());
        verifiedV1MarkerTables.add(tableKey);
    }

    OpenTableWriter getOrCreateWriterLocked(
            TableHandle tableHandle, SyncStage stage, Set<Integer> primaryKeyFieldIds) {
        String key = tableHandle.id().toString();
        OpenTableWriter existing = openWriters.get(key);
        if (existing != null) {
            if (existing.stage == stage) {
                existing.tableHandle = tableHandle;
                return existing;
            }
            try {
                commitLocked(key, CommitTrigger.FINAL);
            } catch (Exception e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_COMMIT_FAILED,
                        "Failed committing prior stage before switching to " + stage,
                        e,
                        config.getSecretRedactor());
            }
        }
        long nextSeq = stateStore.nextSeq(tableHandle.id());
        OpenTableWriter created = new OpenTableWriter();
        created.tableHandle = tableHandle;
        created.stage = stage;
        created.strategy =
                WriteStrategyFactory.create(
                        tableHandle,
                        stage,
                        stateStore.commitUser(),
                        nextSeq,
                        primaryKeyFieldIds,
                        config.getWriteOptions());
        openWriters.put(key, created);
        return created;
    }

    List<MicroBatchCoordinator.CallbackReservation> commitLocked(
            String tableKey, CommitTrigger trigger) throws Exception {
        OpenTableWriter ctx = openWriters.remove(tableKey);
        if (ctx == null || ctx.strategy == null) {
            return Collections.emptyList();
        }
        long records = ctx.strategy.pendingRecords();
        WriteResult writeResult;
        try {
            writeResult = ctx.strategy.complete();
        } catch (IOException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_WRITE_FAILED,
                    "Failed closing writer for table " + ctx.tableHandle.id() + ": " + e.getMessage(),
                    e,
                    config.getSecretRedactor());
        }
        if (writeResult.dataFiles().length == 0 && writeResult.deleteFiles().length == 0) {
            if (ctx.stage == SyncStage.CDC) {
                return microBatchCoordinator.markCommitted(
                        microBatchCoordinator.captureCommitTarget(tableKey));
            }
            return Collections.emptyList();
        }

        MicroBatchCoordinator.CommitTarget target = microBatchCoordinator.captureCommitTarget(tableKey);
        CommitUnit unit =
                new CommitUnit(
                        ctx.tableHandle,
                        ctx.strategy.commitSeq(),
                        writeResult,
                        target,
                        ctx.lastOffsetText,
                        trigger,
                        records);
        commitCoordinator.commit(ctx.tableHandle, unit);

        if (ctx.stage == SyncStage.CDC
                && ctx.tableHandle.formatVersion() == 1
                && stateStore != null) {
            for (Map.Entry<String, Object> laneOffset : ctx.lastOffsetByLane.entrySet()) {
                stateStore.markOffsetCommitted(laneOffset.getKey(), laneOffset.getValue());
            }
        }

        List<MicroBatchCoordinator.CallbackReservation> ready =
                microBatchCoordinator.markCommitted(target);
        return ctx.stage == SyncStage.CDC ? ready : Collections.emptyList();
    }

    void flushAllOpenTables(CommitTrigger trigger, OffsetCallbackDispatcher callbacks)
            throws Exception {
        for (String tableKey : new ArrayList<>(openWriters.keySet())) {
            OpenTableWriter ctx = openWriters.get(tableKey);
            if (ctx == null) {
                continue;
            }
            List<MicroBatchCoordinator.CallbackReservation> ready;
            synchronized (lockFor(ctx.tableHandle.id())) {
                ready = commitLocked(tableKey, trigger);
            }
            callbacks.dispatch(ready);
        }
    }

    void commitDueTables(OffsetCallbackDispatcher callbacks) throws Exception {
        long nowMs = System.currentTimeMillis();
        for (String tableKey : new ArrayList<>(openWriters.keySet())) {
            if (!microBatchCoordinator.shouldCommit(tableKey, nowMs)) {
                continue;
            }
            OpenTableWriter ctx = openWriters.get(tableKey);
            if (ctx == null) {
                continue;
            }
            List<MicroBatchCoordinator.CallbackReservation> ready;
            try {
                synchronized (lockFor(ctx.tableHandle.id())) {
                    if (!microBatchCoordinator.shouldCommit(tableKey, System.currentTimeMillis())) {
                        continue;
                    }
                    ready = commitLocked(tableKey, CommitTrigger.TIME);
                }
            } catch (Exception e) {
                abortQuietly(tableKey);
                throw e;
            }
            callbacks.dispatch(ready);
        }
    }

    void evictTable(TableIdentifier id) {
        String tableKey = id.toString();
        openWriters.remove(tableKey);
        recoveredTables.remove(tableKey);
        verifiedV1MarkerTables.remove(tableKey);
        if (microBatchCoordinator != null) {
            microBatchCoordinator.removeTable(tableKey);
        }
        if (stateStore != null) {
            stateStore.clearTableState(id);
        }
    }

    void abortQuietly(String tableKey) {
        OpenTableWriter ctx = openWriters.remove(tableKey);
        if (ctx != null && ctx.strategy != null) {
            try {
                ctx.strategy.abort();
            } catch (Exception ignored) {
                // best effort cleanup on failure
            }
        }
    }

    void abortAllQuietly() {
        for (String key : new ArrayList<>(openWriters.keySet())) {
            abortQuietly(key);
        }
    }
}
