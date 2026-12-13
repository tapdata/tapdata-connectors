package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.catalog.CatalogConfig;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.catalog.CatalogProvider;
import io.tapdata.connector.iceberg.catalog.CatalogProviderFactory;
import io.tapdata.connector.iceberg.commit.CommitCoordinator;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.CommitTrigger;
import io.tapdata.connector.iceberg.commit.CommitUnit;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.OffsetReplayFilter;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import io.tapdata.connector.iceberg.record.RowMapper;
import io.tapdata.connector.iceberg.schema.OperationMarkerColumn;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.connector.iceberg.schema.TapTypeMapper;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.table.TableResolver;
import io.tapdata.connector.iceberg.write.SyncStage;
import io.tapdata.connector.iceberg.write.WriteEnvelope;
import io.tapdata.connector.iceberg.write.WriteStrategy;
import io.tapdata.connector.iceberg.write.WriteStrategyFactory;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.ControlEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Core orchestration service for the Iceberg target connector.
 */
public class IcebergService {

    private static final class OpenTableWriter {
        TableHandle tableHandle;
        SyncStage stage;
        WriteStrategy strategy;
        String lastOffsetText;
        final Map<String, Object> lastOffsetByLane = new java.util.LinkedHashMap<>();
    }

    private final TapConnectionContext connectionContext;
    private final Log log;
    private final RowMapper rowMapper = new RowMapper();
    private final ConcurrentHashMap<String, Object> tableLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, OpenTableWriter> openWriters = new ConcurrentHashMap<>();
    private final Set<String> recoveredTables = ConcurrentHashMap.newKeySet();
    private final Set<String> verifiedV1MarkerTables = ConcurrentHashMap.newKeySet();
    private final Object callbackExecutionLock = new Object();
    private final AtomicReference<Throwable> stickyFailure = new AtomicReference<>();

    private IcebergConfig config;
    private CatalogHandle catalogHandle;
    private TableResolver tableResolver;
    private CommitStateStore stateStore;
    private TableCommitter tableCommitter;
    private CommitCoordinator commitCoordinator;
    private MicroBatchCoordinator microBatchCoordinator;
    private OffsetReplayFilter offsetReplayFilter;
    private StopController stopController;
    private ScheduledExecutorService timedCommitScheduler;
    private Consumer<Object> flushOffsetCallback;

    public IcebergService(TapConnectionContext connectionContext) {
        this.connectionContext = connectionContext;
        this.log = connectionContext == null ? null : connectionContext.getLog();
    }

    /** Constructor with dependency injection for unit testing without PDK runtime. */
    public IcebergService(
            IcebergConfig config,
            CatalogHandle catalogHandle,
            CommitStateStore stateStore,
            TableCommitter tableCommitter,
            MicroBatchCoordinator microBatchCoordinator,
            Consumer<Object> flushOffsetCallback,
            Log log) {
        this.connectionContext = null;
        this.log = log;
        this.config = config;
        this.catalogHandle = catalogHandle;
        this.tableResolver = new TableResolver(catalogHandle, config);
        this.stateStore = stateStore;
        this.tableCommitter = tableCommitter;
        this.commitCoordinator =
                new CommitCoordinator(
                        tableCommitter,
                        stateStore,
                        config.getWriteOptions().getCommitTimeoutMs(),
                        log,
                        config.getSecretRedactor());
        this.microBatchCoordinator = microBatchCoordinator;
        this.offsetReplayFilter = new OffsetReplayFilter(stateStore, log);
        this.stopController =
                new StopController(
                        config.getWriteOptions().getStopTimeoutSeconds(),
                        config.getSecretRedactor());
        this.flushOffsetCallback = flushOffsetCallback;
        startTimedCommitScheduler();
    }

    public void start() throws Exception {
        IcebergConfig.checkJavaVersion();
        this.config =
                IcebergConfig.fromMaps(
                        connectionContext.getConnectionConfig(),
                        connectionContext.getNodeConfig(),
                        connectionContext.getTableNodeConfig());
        CatalogProvider provider = CatalogProviderFactory.create(config.getCatalogType());
        this.catalogHandle = provider.create(CatalogConfig.from(config));
        this.tableResolver = new TableResolver(catalogHandle, config);
        this.flushOffsetCallback = connectionContext.getFlushOffsetCallback();
        this.microBatchCoordinator =
                new MicroBatchCoordinator(
                        config.getWriteOptions().getMicroBatchMaxRecords(),
                        config.getWriteOptions().getCommitIntervalMs());
        this.stopController =
                new StopController(
                        config.getWriteOptions().getStopTimeoutSeconds(),
                        config.getSecretRedactor());
        if (connectionContext instanceof TapConnectorContext) {
            bindStateStore(((TapConnectorContext) connectionContext).getStateMap());
        }
        startTimedCommitScheduler();
    }

    protected synchronized void bindStateStore(KVMap<Object> stateMap) {
        if (this.stateStore != null || stateMap == null) {
            return;
        }
        this.stateStore = new CommitStateStore(stateMap);
        String commitUser = stateStore.commitUser();
        CommitPlanner planner = new CommitPlanner(commitUser);
        this.tableCommitter = new TableCommitter(planner, commitUser);
        this.commitCoordinator =
                new CommitCoordinator(
                        tableCommitter,
                        stateStore,
                        config.getWriteOptions().getCommitTimeoutMs(),
                        log,
                        config.getSecretRedactor());
        this.offsetReplayFilter = new OffsetReplayFilter(stateStore, log);
    }

    public void stop() throws Exception {
        shutdownTimedCommitScheduler();
        if (stopController == null) {
            abortAndClearAllOpenWritersQuietly();
            if (commitCoordinator != null) {
                commitCoordinator.shutdown();
            }
            if (catalogHandle != null) {
                catalogHandle.close();
            }
            return;
        }
        stopController.executeStop(
                () -> flushAllOpenTables(CommitTrigger.FINAL),
                this::abortAndClearAllOpenWritersQuietly,
                () -> {
                    if (commitCoordinator != null) {
                        commitCoordinator.shutdown();
                    }
                },
                catalogHandle);
    }

    private void startTimedCommitScheduler() {
        if (microBatchCoordinator == null || config == null) {
            return;
        }
        long intervalMs = config.getWriteOptions().getCommitIntervalMs();
        long pollMs = Math.max(25L, Math.min(1000L, intervalMs / 4L));
        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "iceberg-timed-commit");
                            t.setDaemon(true);
                            return t;
                        });
        this.timedCommitScheduler = scheduler;
        scheduler.scheduleAtFixedRate(this::flushTimedOutTables, pollMs, pollMs, TimeUnit.MILLISECONDS);
    }

    private void shutdownTimedCommitScheduler() {
        ScheduledExecutorService scheduler = this.timedCommitScheduler;
        this.timedCommitScheduler = null;
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void flushTimedOutTables() {
        if (stickyFailure.get() != null
                || (stopController != null && stopController.isStopping())
                || microBatchCoordinator == null
                || commitCoordinator == null) {
            return;
        }
        long nowMs = System.currentTimeMillis();
        for (String tableKey : new ArrayList<>(openWriters.keySet())) {
            if (stickyFailure.get() != null
                    || (stopController != null && stopController.isStopping())) {
                return;
            }
            if (!microBatchCoordinator.shouldCommit(tableKey, nowMs)) {
                continue;
            }
            OpenTableWriter ctx = openWriters.get(tableKey);
            if (ctx == null) {
                continue;
            }
            List<MicroBatchCoordinator.CallbackReservation> ready = Collections.emptyList();
            try {
                synchronized (tableLock(ctx.tableHandle.id())) {
                    if (stickyFailure.get() != null
                            || (stopController != null && stopController.isStopping())) {
                        return;
                    }
                    if (!microBatchCoordinator.shouldCommit(tableKey, System.currentTimeMillis())) {
                        continue;
                    }
                    ready = commitTableLocked(tableKey, CommitTrigger.TIME);
                }
                executeCallbacks(ready);
            } catch (IcebergConnectorException e) {
                abortOpenWriterQuietly(tableKey);
                recordStickyFailure(e);
                return;
            } catch (Exception e) {
                abortOpenWriterQuietly(tableKey);
                IcebergConnectorException wrapped =
                        new IcebergConnectorException(
                                IcebergErrorCode.ICEBERG_COMMIT_FAILED,
                                "Background timed commit failed for table " + tableKey + ": " + e.getMessage(),
                                e,
                                config == null ? null : config.getSecretRedactor());
                logWriteRejected(tableKey, wrapped.getErrorCode(), 0, wrapped.getMessage());
                recordStickyFailure(wrapped);
                return;
            }
        }
    }

    public void closeQuietly() {
        try {
            stop();
        } catch (Exception ignored) {
            // ignored during connection test cleanup
        }
    }

    public void connectionTest(Consumer<TestItem> consumer) throws Exception {
        try {
            IcebergConfig.checkJavaVersion();
            consumer.accept(new TestItem("Java Version (>= 17)", TestItem.RESULT_SUCCESSFULLY, null));
        } catch (IcebergConnectorException e) {
            consumer.accept(new TestItem("Java Version (>= 17)", TestItem.RESULT_FAILED, e.getMessage()));
            throw e;
        }
        IcebergConfig testConfig;
        CatalogProvider provider;
        SecretRedactor fallbackRedactor = buildConnectionRedactor(connectionContext.getConnectionConfig());
        try {
            testConfig =
                    IcebergConfig.fromMaps(
                            connectionContext.getConnectionConfig(),
                            connectionContext.getNodeConfig(),
                            connectionContext.getTableNodeConfig());
            provider = CatalogProviderFactory.create(testConfig.getCatalogType());
            consumer.accept(new TestItem("Configuration", TestItem.RESULT_SUCCESSFULLY, null));
        } catch (IcebergConnectorException e) {
            consumer.accept(
                    new TestItem("Configuration", TestItem.RESULT_FAILED, fallbackRedactor.redact(e.getMessage())));
            throw e;
        }
        try {
            provider.testConnection(CatalogConfig.from(testConfig));
            consumer.accept(new TestItem("Catalog Connection", TestItem.RESULT_SUCCESSFULLY, null));
        } catch (IcebergConnectorException e) {
            String safeMsg = testConfig.getSecretRedactor().redact(e.getMessage());
            consumer.accept(new TestItem("Catalog Connection", TestItem.RESULT_FAILED, safeMsg));
            throw e;
        }
    }

    public int tableCount() {
        return tableResolver.listTables(Namespace.of(config.getNamespace())).size();
    }

    public List<TapTable> discoverTables(List<String> tables) {
        Namespace ns = Namespace.of(config.getNamespace());
        List<TableIdentifier> ids = tableResolver.listTables(ns);
        Set<String> filter = tables == null || tables.isEmpty() ? null : new LinkedHashSet<>(tables);
        List<TapTable> result = new ArrayList<>();
        for (TableIdentifier id : ids) {
            if (filter != null && !filter.contains(id.name())) {
                continue;
            }
            TableHandle handle = tableResolver.load(id);
            result.add(TapSchemaMapper.toTapTable(id.name(), handle.table()));
        }
        return result;
    }

    public WriteListResult<TapRecordEvent> writeRecords(
            TapConnectorContext connectorContext,
            List<TapRecordEvent> events,
            TapTable tapTable)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("writeRecords");
        if (connectorContext != null) {
            if (flushOffsetCallback == null) {
                flushOffsetCallback = connectorContext.getFlushOffsetCallback();
            }
            bindStateStore(connectorContext.getStateMap());
        }
        if (events == null || events.isEmpty()) {
            return new WriteListResult<>();
        }
        TableIdentifier id = tableResolver.identifierOf(tapTable.getName());
        String tableKey = id.toString();
        List<MicroBatchCoordinator.CallbackReservation> readyCallbacks = Collections.emptyList();
        WriteListResult<TapRecordEvent> result = new WriteListResult<>();

        synchronized (tableLock(id)) {
            checkStickyFailure();
            try {
                TableHandle tableHandle = tableResolver.load(id);
                ensureTableRecoveredLocked(tableHandle);
                if (tableHandle.formatVersion() == 1 && !verifiedV1MarkerTables.contains(tableKey)) {
                    Set<String> sourceCols =
                            tapTable.getNameFieldMap() == null
                                    ? Collections.emptySet()
                                    : tapTable.getNameFieldMap().keySet();
                    OperationMarkerColumn.ensureOnV1Table(
                            tableHandle, sourceCols, config.getWriteOptions());
                    verifiedV1MarkerTables.add(tableKey);
                }
                BatchMetadata meta = validateBatchAdmission(events, tapTable, tableHandle);
                SyncStage stage = meta.cdc ? SyncStage.CDC : SyncStage.INITIAL_SYNC;

                OpenTableWriter writerCtx =
                        getOrCreateWriterLocked(tableHandle, stage, meta.primaryKeyFieldIds);

                Set<String> v1SysCols =
                        OperationMarkerColumn.systemColumns(
                                config.getWriteOptions(), tableHandle.formatVersion());

                int writtenEvents = 0;
                int insertedCount = 0;
                int updatedCount = 0;
                int deletedCount = 0;
                Schema deleteSchema =
                        tableHandle.formatVersion() >= 2 && meta.cdc
                                ? TypeUtil.select(tableHandle.schema(), meta.primaryKeyFieldIds)
                                : null;

                for (TapRecordEvent event : events) {
                    if (writerCtx.strategy.requiresRollBeforeNextWrite()) {
                        readyCallbacks =
                                mergeCallbacks(
                                        readyCallbacks,
                                        commitTableLocked(tableKey, CommitTrigger.SIZE));
                        writerCtx =
                                getOrCreateWriterLocked(tableHandle, stage, meta.primaryKeyFieldIds);
                    }
                    if (!meta.cdc) {
                        Map<String, Object> after = extractInitialAfter(event);
                        Record rec = rowMapper.toRecord(tableHandle, after, v1SysCols);
                        writerCtx.strategy.write(WriteEnvelope.insert(rec, null));
                        writtenEvents++;
                        insertedCount++;
                    } else if (tableHandle.formatVersion() >= 2) {
                        if (event instanceof TapInsertRecordEvent) {
                            Map<String, Object> after = ((TapInsertRecordEvent) event).getAfter();
                            Record rec = rowMapper.toRecord(tableHandle, after, v1SysCols);
                            Record key = rowMapper.toKeyRecord(tableHandle, deleteSchema, after);
                            writerCtx.strategy.write(WriteEnvelope.insert(rec, key));
                            insertedCount++;
                        } else if (event instanceof TapUpdateRecordEvent) {
                            TapUpdateRecordEvent upd = (TapUpdateRecordEvent) event;
                            Map<String, Object> before = upd.getBefore();
                            Map<String, Object> after = upd.getAfter();
                            if (rowMapper.isPrimaryKeyChanged(
                                    tableHandle, meta.primaryKeyNames, before, after)) {
                                Record oldKey =
                                        rowMapper.toKeyRecord(tableHandle, deleteSchema, before);
                                writerCtx.strategy.write(WriteEnvelope.delete(null, oldKey));
                                Record newRec = rowMapper.toRecord(tableHandle, after, v1SysCols);
                                Record newKey =
                                        rowMapper.toKeyRecord(tableHandle, deleteSchema, after);
                                writerCtx.strategy.write(WriteEnvelope.insert(newRec, newKey));
                            } else {
                                Record rec = rowMapper.toRecord(tableHandle, after, v1SysCols);
                                Record key = rowMapper.toKeyRecord(tableHandle, deleteSchema, after);
                                writerCtx.strategy.write(WriteEnvelope.update(rec, key));
                            }
                            updatedCount++;
                        } else if (event instanceof TapDeleteRecordEvent) {
                            Map<String, Object> before = ((TapDeleteRecordEvent) event).getBefore();
                            Record key = rowMapper.toKeyRecord(tableHandle, deleteSchema, before);
                            writerCtx.strategy.write(WriteEnvelope.delete(null, key));
                            deletedCount++;
                        }
                        writtenEvents++;
                        updateLastOffsetText(writerCtx, event);
                    } else {
                        // Format version 1 CDC: filter already-committed replays, append with op marker & monotonic order
                        Map<String, Object> info = event.getInfo();
                        String lane = extractFirstSourceLane(info.get(TapCallbackOffset.KEY_NODE_IDS));
                        Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
                        if (offsetReplayFilter != null
                                && offsetReplayFilter.alreadyCommitted(lane, streamOffset)) {
                            // Discard duplicated data row; offset still reserved below
                            continue;
                        }
                        if (event instanceof TapInsertRecordEvent) {
                            Record rec =
                                    rowMapper.toRecord(
                                            tableHandle,
                                            ((TapInsertRecordEvent) event).getAfter(),
                                            v1SysCols);
                            writerCtx.strategy.write(WriteEnvelope.insert(rec, null));
                            insertedCount++;
                        } else if (event instanceof TapUpdateRecordEvent) {
                            TapUpdateRecordEvent upd = (TapUpdateRecordEvent) event;
                            Map<String, Object> before = upd.getBefore();
                            Map<String, Object> after = upd.getAfter();
                            if (rowMapper.isPrimaryKeyChanged(
                                    tableHandle, meta.primaryKeyNames, before, after)) {
                                Record delRec = rowMapper.toRecord(tableHandle, before, v1SysCols);
                                writerCtx.strategy.write(WriteEnvelope.delete(delRec, null));
                                if (writerCtx.strategy.requiresRollBeforeNextWrite()) {
                                    readyCallbacks =
                                            mergeCallbacks(
                                                    readyCallbacks,
                                                    commitTableLocked(tableKey, CommitTrigger.SIZE));
                                    writerCtx =
                                            getOrCreateWriterLocked(
                                                    tableHandle, stage, meta.primaryKeyFieldIds);
                                }
                                Record insRec = rowMapper.toRecord(tableHandle, after, v1SysCols);
                                writerCtx.strategy.write(WriteEnvelope.insert(insRec, null));
                            } else {
                                Record updRec = rowMapper.toRecord(tableHandle, after, v1SysCols);
                                writerCtx.strategy.write(WriteEnvelope.update(updRec, null));
                            }
                            updatedCount++;
                        } else if (event instanceof TapDeleteRecordEvent) {
                            Record delRec =
                                    rowMapper.toRecord(
                                            tableHandle,
                                            ((TapDeleteRecordEvent) event).getBefore(),
                                            v1SysCols);
                            writerCtx.strategy.write(WriteEnvelope.delete(delRec, null));
                            deletedCount++;
                        }
                        writtenEvents++;
                        updateLastOffsetText(writerCtx, event);
                    }
                }

                result.incrementInserted(insertedCount);
                result.incrementModified(updatedCount);
                result.incrementRemove(deletedCount);

                if (!meta.cdc) {
                    boolean commitBySize = microBatchCoordinator.acceptInitial(tableKey, writtenEvents);
                    if (commitBySize) {
                        commitTableLocked(tableKey, CommitTrigger.SIZE);
                    }
                } else {
                    long nowMs = System.currentTimeMillis();
                    MicroBatchCoordinator.Decision decision =
                            writtenEvents > 0
                                    ? microBatchCoordinator.acceptCdc(
                                            tableKey, writtenEvents, meta.sourceLanes, nowMs)
                                    : new MicroBatchCoordinator.Decision(0L, 0L, false, false);
                    reserveCdcOffsetsForBatch(events, tapTable.getName());
                    if (decision.shouldCommit()) {
                        CommitTrigger trigger =
                                decision.isBySize() ? CommitTrigger.SIZE : CommitTrigger.TIME;
                        readyCallbacks =
                                mergeCallbacks(
                                        readyCallbacks, commitTableLocked(tableKey, trigger));
                    } else if (writtenEvents == 0) {
                        readyCallbacks =
                                mergeCallbacks(
                                        readyCallbacks,
                                        microBatchCoordinator.drainReadyReservations());
                    }
                }
            } catch (IOException e) {
                abortOpenWriterQuietly(tableKey);
                IcebergConnectorException wrapped =
                        new IcebergConnectorException(
                                IcebergErrorCode.ICEBERG_WRITE_FAILED,
                                "Failed writing Iceberg data files for table "
                                        + id
                                        + ": "
                                        + e.getMessage(),
                                e,
                                config.getSecretRedactor());
                logWriteRejected(tableKey, wrapped.getErrorCode(), events.size(), wrapped.getMessage());
                recordStickyFailure(wrapped);
                throw wrapped;
            } catch (IcebergConnectorException e) {
                abortOpenWriterQuietly(tableKey);
                if (e.getErrorCode() != IcebergErrorCode.ICEBERG_COMMIT_FAILED
                        && e.getErrorCode() != IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN) {
                    logWriteRejected(tableKey, e.getErrorCode(), events.size(), e.getMessage());
                }
                recordStickyFailure(e);
                throw e;
            } catch (RuntimeException e) {
                abortOpenWriterQuietly(tableKey);
                logWriteRejected(tableKey, IcebergErrorCode.ICEBERG_WRITE_FAILED, events.size(), e.getMessage());
                recordStickyFailure(e);
                throw e;
            }
        }

        executeCallbacks(readyCallbacks);
        return result;
    }

    public CreateTableOptions createTable(
            TapConnectorContext connectorContext, TapCreateTableEvent event) throws Exception {
        checkStickyFailure();
        ensureAccepting("createTable");
        bindContextIfNeeded(connectorContext);
        TapTable tapTable = event.getTable();
        TableIdentifier id = tableResolver.identifierOf(tapTable.getName());
        CreateTableOptions options = new CreateTableOptions();
        synchronized (tableLock(id)) {
            if (tableResolver.exists(id)) {
                options.setTableExists(true);
                tableResolver.load(id);
            } else {
                options.setTableExists(false);
                tableResolver.create(id, tapTable, config.tableSettingsFor(tapTable.getName()));
            }
        }
        return options;
    }

    public void dropTable(TapConnectorContext connectorContext, TapDropTableEvent event)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("dropTable");
        bindContextIfNeeded(connectorContext);
        TableIdentifier id = tableResolver.identifierOf(event.getTableId());
        String tableKey = id.toString();
        List<MicroBatchCoordinator.CallbackReservation> readyCallbacks;
        synchronized (tableLock(id)) {
            readyCallbacks = commitTableLocked(tableKey, CommitTrigger.DDL);
            tableResolver.drop(id, true);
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
        executeCallbacks(readyCallbacks);
    }

    public void clearTable(TapConnectorContext connectorContext, TapClearTableEvent event)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("clearTable");
        bindContextIfNeeded(connectorContext);
        TableIdentifier id = tableResolver.identifierOf(event.getTableId());
        String tableKey = id.toString();
        List<MicroBatchCoordinator.CallbackReservation> readyCallbacks;
        synchronized (tableLock(id)) {
            readyCallbacks = commitTableLocked(tableKey, CommitTrigger.DDL);
            TableHandle handle = tableResolver.load(id);
            handle.table().refresh();
            handle.table()
                    .newDelete()
                    .deleteFromRowFilter(Expressions.alwaysTrue())
                    .commit();
        }
        executeCallbacks(readyCallbacks);
    }

    private void bindContextIfNeeded(TapConnectorContext connectorContext) {
        if (connectorContext != null) {
            if (flushOffsetCallback == null) {
                flushOffsetCallback = connectorContext.getFlushOffsetCallback();
            }
            bindStateStore(connectorContext.getStateMap());
        }
    }

    public void createIndex(
            TapConnectorContext connectorContext, TapTable table, TapCreateIndexEvent event) {
        // Explicitly accepted and ignored (no-op)
    }

    public void processControl(TapConnectorContext connectorContext, ControlEvent controlEvent)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("processControl");
        if (connectorContext != null && flushOffsetCallback == null) {
            flushOffsetCallback = connectorContext.getFlushOffsetCallback();
        }
        if (!(controlEvent instanceof HeartbeatEvent)) {
            return;
        }
        HeartbeatEvent hb = (HeartbeatEvent) controlEvent;
        try {
            Map<String, Object> info = hb.getInfo();
            String stage = normalizeSyncStage(info == null ? null : info.get(TapCallbackOffset.KEY_SYNC_STAGE));
            if ("INITIAL_SYNC".equals(stage)) {
                return;
            }
            if (flushOffsetCallback == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                        "CDC Heartbeat requires bound flushOffsetCallback");
            }
            Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
            if (streamOffset == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_OFFSET_MISSING, "CDC Heartbeat requires streamOffset");
            }
            Object sourceTime = info.get(TapCallbackOffset.KEY_SOURCE_TIME);
            if (!(sourceTime instanceof Long)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                        "CDC Heartbeat requires a Long sourceTime");
            }
            String sourceLane = extractFirstSourceLane(info.get(TapCallbackOffset.KEY_NODE_IDS));
            TapCallbackOffset payload =
                    new TapCallbackOffset()
                            .streamOffset(streamOffset)
                            .syncStage("CDC")
                            .sourceTime((Long) sourceTime)
                            .nodeIds(info.get(TapCallbackOffset.KEY_NODE_IDS));
            payload.put(TapCallbackOffset.KEY_EVENT_TIME, hb.getReferenceTime());

            MicroBatchCoordinator.CallbackReservation ready =
                    microBatchCoordinator.registerControl(sourceLane, payload);
            if (ready != null) {
                executeCallbacks(Collections.singletonList(ready));
            }
        } catch (IcebergConnectorException e) {
            logWriteRejected("_control", e.getErrorCode(), 1, e.getMessage());
            recordStickyFailure(e);
            throw e;
        } catch (RuntimeException e) {
            IcebergConnectorException wrapped =
                    new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_WRITE_FAILED,
                            "Failed processing control event: " + e.getMessage(),
                            e,
                            config == null ? null : config.getSecretRedactor());
            logWriteRejected("_control", wrapped.getErrorCode(), 1, wrapped.getMessage());
            recordStickyFailure(wrapped);
            throw wrapped;
        }
    }

    public void afterInitialSync(TapConnectorContext connectorContext, TapTable table)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("afterInitialSync");
        if (table == null) {
            return;
        }
        TableIdentifier id = tableResolver.identifierOf(table.getName());
        synchronized (tableLock(id)) {
            checkStickyFailure();
            commitTableLocked(id.toString(), CommitTrigger.FINAL);
        }
    }

    public void handleUnsupportedDdl(TapConnectorContext connectorContext, TapDDLEvent event) {
        String eventName = event == null ? "null" : event.getClass().getSimpleName();
        String tableId = event == null ? "unknown" : String.valueOf(event.getTableId());
        IcebergConnectorException failure =
                new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_DDL_UNSUPPORTED,
                        "Unsupported DDL event '" + eventName + "' on table '" + tableId + "'");
        logWriteRejected(tableId, failure.getErrorCode(), 1, failure.getMessage());
        recordStickyFailure(failure);
        throw failure;
    }

    private void ensureAccepting(String operation) {
        if (stopController != null) {
            stopController.ensureAccepting(operation);
        }
    }

    private void logWriteRejected(
            String table, IcebergErrorCode errorCode, int batchSize, String message) {
        if (log == null) {
            return;
        }
        SecretRedactor redactor = config == null ? SecretRedactor.empty() : config.getSecretRedactor();
        log.error(
                "event=iceberg_write_rejected table={} errorCode={} batchSize={} message={}",
                table,
                errorCode.name(),
                batchSize,
                redactor.redact(message == null ? "" : message));
    }

    protected void flushAllOpenTables(CommitTrigger trigger) throws Exception {
        List<String> keys = new ArrayList<>(openWriters.keySet());
        for (String tableKey : keys) {
            OpenTableWriter ctx = openWriters.get(tableKey);
            if (ctx == null) {
                continue;
            }
            List<MicroBatchCoordinator.CallbackReservation> ready;
            synchronized (tableLock(ctx.tableHandle.id())) {
                ready = commitTableLocked(tableKey, trigger);
            }
            executeCallbacks(ready);
        }
    }

    protected List<MicroBatchCoordinator.CallbackReservation> commitTableLocked(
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
                MicroBatchCoordinator.CommitTarget target =
                        microBatchCoordinator.captureCommitTarget(tableKey);
                return microBatchCoordinator.markCommitted(target);
            }
            return Collections.emptyList();
        }

        MicroBatchCoordinator.CommitTarget target =
                microBatchCoordinator.captureCommitTarget(tableKey);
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

        if (ctx.stage == SyncStage.CDC && ctx.tableHandle.formatVersion() == 1 && stateStore != null) {
            for (Map.Entry<String, Object> laneOffset : ctx.lastOffsetByLane.entrySet()) {
                stateStore.markOffsetCommitted(laneOffset.getKey(), laneOffset.getValue());
            }
        }

        List<MicroBatchCoordinator.CallbackReservation> ready =
                microBatchCoordinator.markCommitted(target);
        return ctx.stage == SyncStage.CDC ? ready : Collections.emptyList();
    }

    protected OpenTableWriter getOrCreateWriterLocked(
            TableHandle tableHandle, SyncStage stage, Set<Integer> primaryKeyFieldIds) {
        String key = tableHandle.id().toString();
        OpenTableWriter existing = openWriters.get(key);
        if (existing != null) {
            if (existing.stage == stage) {
                existing.tableHandle = tableHandle;
                return existing;
            }
            try {
                commitTableLocked(key, CommitTrigger.FINAL);
            } catch (Exception e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_COMMIT_FAILED,
                        "Failed committing prior stage before switching to " + stage,
                        e,
                        config.getSecretRedactor());
            }
        }
        long nextSeq = stateStore.nextSeq(tableHandle.id());
        WriteStrategy strategy =
                WriteStrategyFactory.create(
                        tableHandle,
                        stage,
                        stateStore.commitUser(),
                        nextSeq,
                        primaryKeyFieldIds,
                        config.getWriteOptions());
        OpenTableWriter created = new OpenTableWriter();
        created.tableHandle = tableHandle;
        created.stage = stage;
        created.strategy = strategy;
        openWriters.put(key, created);
        return created;
    }

    protected void ensureTableRecoveredLocked(TableHandle tableHandle) {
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

    protected void abortOpenWriterQuietly(String tableKey) {
        OpenTableWriter ctx = openWriters.remove(tableKey);
        if (ctx != null && ctx.strategy != null) {
            try {
                ctx.strategy.abort();
            } catch (Exception ignored) {
                // best effort cleanup on failure
            }
        }
    }

    protected void abortAndClearAllOpenWritersQuietly() {
        for (String key : new ArrayList<>(openWriters.keySet())) {
            abortOpenWriterQuietly(key);
        }
    }

    private void updateLastOffsetText(OpenTableWriter writerCtx, TapRecordEvent event) {
        Map<String, Object> info = event.getInfo();
        if (info == null) {
            return;
        }
        Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
        if (streamOffset != null) {
            writerCtx.lastOffsetText = streamOffset.toString();
            String lane = extractFirstSourceLane(info.get(TapCallbackOffset.KEY_NODE_IDS));
            writerCtx.lastOffsetByLane.put(lane, streamOffset);
        }
    }

    protected void reserveCdcOffsetsForBatch(List<TapRecordEvent> events, String tableName) {
        for (TapRecordEvent event : events) {
            Map<String, Object> info = event.getInfo();
            if (info == null) {
                continue;
            }
            Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
            if (streamOffset == null) {
                continue;
            }
            String lane = extractFirstSourceLane(info.get(TapCallbackOffset.KEY_NODE_IDS));
            TapCallbackOffset payload =
                    new TapCallbackOffset()
                            .streamOffset(streamOffset)
                            .tableId(tableName)
                            .syncStage("CDC")
                            .sourceTime((Long) info.get(TapCallbackOffset.KEY_SOURCE_TIME))
                            .nodeIds(info.get(TapCallbackOffset.KEY_NODE_IDS));
            if (event.getReferenceTime() != null) {
                payload.eventTime(event.getReferenceTime());
            }
            microBatchCoordinator.reserveCdcOffset(lane, payload);
        }
    }

    private static Map<String, Object> extractInitialAfter(TapRecordEvent event) {
        if (event instanceof TapInsertRecordEvent) {
            return ((TapInsertRecordEvent) event).getAfter();
        }
        if (event instanceof TapUpdateRecordEvent) {
            return ((TapUpdateRecordEvent) event).getAfter();
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_BATCH_INVALID,
                "Unsupported event type in INITIAL_SYNC: " + event.getClass().getSimpleName());
    }

    protected BatchMetadata validateBatchAdmission(
            List<TapRecordEvent> events, TapTable tapTable, TableHandle tableHandle) {
        String expectedTable = tapTable.getName();
        int formatVersion = tableHandle.formatVersion();
        TableSettings settings = config.tableSettingsFor(expectedTable);

        PrimaryKeyResolution pkRes = resolveAndValidatePrimaryKeys(tableHandle, tapTable, settings);
        validateWriteSchemaCompatibility(tapTable, tableHandle);

        Boolean isCdc = null;
        Set<String> sourceLanes = new LinkedHashSet<>();

        for (TapRecordEvent event : events) {
            if (event.getTableId() != null && !expectedTable.equals(event.getTableId())) {
                throw rejectBatch(
                        tableHandle.id(),
                        events.size(),
                        IcebergErrorCode.ICEBERG_BATCH_INVALID,
                        "Batch spans multiple tables: expected '"
                                + expectedTable
                                + "', found '"
                                + event.getTableId()
                                + "'");
            }

            Map<String, Object> info = event.getInfo();
            String stage =
                    normalizeSyncStage(
                            info == null ? null : info.get(TapRecordEvent.INFO_KEY_SYNC_STAGE));
            boolean eventCdc = "CDC".equals(stage);
            if (isCdc != null && isCdc != eventCdc) {
                throw rejectBatch(
                        tableHandle.id(),
                        events.size(),
                        IcebergErrorCode.ICEBERG_BATCH_INVALID,
                        "Batch mixes INITIAL_SYNC and CDC events");
            }
            isCdc = eventCdc;

            if (eventCdc) {
                String lane = extractFirstSourceLane(info.get(TapCallbackOffset.KEY_NODE_IDS));
                sourceLanes.add(lane);
                Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
                if (streamOffset != null) {
                    if (!(info.get(TapCallbackOffset.KEY_SOURCE_TIME) instanceof Long)) {
                        throw rejectBatch(
                                tableHandle.id(),
                                events.size(),
                                IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                                "Offset-bearing CDC DML requires a Long sourceTime");
                    }
                    if (flushOffsetCallback == null) {
                        throw rejectBatch(
                                tableHandle.id(),
                                events.size(),
                                IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                                "Offset-bearing CDC DML requires bound flushOffsetCallback");
                    }
                }
            }

            if (event instanceof TapInsertRecordEvent) {
                if (((TapInsertRecordEvent) event).getAfter() == null) {
                    throw rejectBatch(
                            tableHandle.id(),
                            events.size(),
                            IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                            "TapInsertRecordEvent missing after image");
                }
            } else if (event instanceof TapUpdateRecordEvent) {
                if (((TapUpdateRecordEvent) event).getAfter() == null) {
                    throw rejectBatch(
                            tableHandle.id(),
                            events.size(),
                            IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                            "TapUpdateRecordEvent missing after image");
                }
            } else if (event instanceof TapDeleteRecordEvent) {
                Map<String, Object> before = ((TapDeleteRecordEvent) event).getBefore();
                if (before == null) {
                    throw rejectBatch(
                            tableHandle.id(),
                            events.size(),
                            IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                            "TapDeleteRecordEvent missing before image");
                }
                if (formatVersion >= 2) {
                    for (String pk : pkRes.names) {
                        if (!before.containsKey(pk)) {
                            throw rejectBatch(
                                    tableHandle.id(),
                                    events.size(),
                                    IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                                    "V2/V3 TapDeleteRecordEvent before image missing primary key '"
                                            + pk
                                            + "'");
                        }
                    }
                }
            }
        }

        return new BatchMetadata(Boolean.TRUE.equals(isCdc), sourceLanes, pkRes.names, pkRes.ids);
    }

    protected PrimaryKeyResolution resolveAndValidatePrimaryKeys(
            TableHandle tableHandle, TapTable tapTable, TableSettings settings) {
        // Explicit table settings override table-registered identifier fields, matching connector-config.md & TapSchemaMapper.
        Set<String> pks = new LinkedHashSet<>();
        if (settings != null && !settings.getPrimaryKeys().isEmpty()) {
            pks.addAll(settings.getPrimaryKeys());
        }
        if (pks.isEmpty()) {
            pks.addAll(tableHandle.identifierFields());
        }
        if (pks.isEmpty()) {
            pks.addAll(TapSchemaMapper.resolvePrimaryKeys(tapTable, settings));
        }
        if (pks.isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_PRIMARY_KEY_MISSING,
                    "No primary key found for table " + tableHandle.id());
        }
        Schema schema = tableHandle.schema();
        Set<Integer> pkIds = new LinkedHashSet<>();
        for (String pk : pks) {
            Types.NestedField field = schema.findField(pk);
            if (field == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_PRIMARY_KEY_MISSING,
                        "Primary key column '" + pk + "' not found in Iceberg table " + tableHandle.id());
            }
            TapTypeMapper.validatePrimaryKeyType(pk, field.type());
            pkIds.add(field.fieldId());
        }
        if (tableHandle.formatVersion() >= 2) {
            TapSchemaMapper.validatePartitionSourcesSubsetOfPrimaryKeys(
                    schema, tableHandle.spec(), pkIds);
        }
        return new PrimaryKeyResolution(pks, pkIds);
    }

    private void validateWriteSchemaCompatibility(TapTable tapTable, TableHandle tableHandle) {
        Schema tableSchema = tableHandle.schema();
        for (Types.NestedField col : tableSchema.columns()) {
            TapTypeMapper.validateSupportedColumnType(col.name(), col.type());
        }
        if (tapTable == null || tapTable.getNameFieldMap() == null || tapTable.getNameFieldMap().isEmpty()) {
            return;
        }
        Set<String> v1SysCols =
                OperationMarkerColumn.systemColumns(
                        config.getWriteOptions(), tableHandle.formatVersion());
        AtomicInteger nestedIdGen = new AtomicInteger(Math.max(1000, tableSchema.highestFieldId() + 1));
        List<Types.NestedField> writeFields = new ArrayList<>();
        for (Types.NestedField col : tableSchema.columns()) {
            if (v1SysCols.contains(col.name())) {
                continue;
            }
            TapField tapField = tapTable.getNameFieldMap().get(col.name());
            if (tapField == null) {
                if (col.isRequired()) {
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_BATCH_INVALID,
                            "Source table '"
                                    + tapTable.getName()
                                    + "' missing required target column '"
                                    + col.name()
                                    + "' on table "
                                    + tableHandle.id());
                }
                continue;
            }
            Type sourceType = TapTypeMapper.toIcebergType(tapField, nestedIdGen);
            Type effectiveType = alignCompatibleTargetType(sourceType, col.type());
            writeFields.add(
                    col.isOptional()
                            ? Types.NestedField.optional(col.fieldId(), col.name(), effectiveType)
                            : Types.NestedField.required(col.fieldId(), col.name(), effectiveType));
        }
        try {
            Schema writeSchema = new Schema(writeFields);
            TypeUtil.validateWriteSchema(tableSchema, writeSchema, false, false);
        } catch (IllegalArgumentException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Write schema incompatible with target table "
                            + tableHandle.id()
                            + ": "
                            + e.getMessage(),
                    e);
        }
    }

    private static Type alignCompatibleTargetType(Type sourceType, Type targetType) {
        if (sourceType.typeId() == Type.TypeID.LIST && targetType.typeId() == Type.TypeID.LIST) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.MAP
                && (targetType.typeId() == Type.TypeID.MAP || targetType.typeId() == Type.TypeID.STRUCT)) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.BINARY && targetType.typeId() == Type.TypeID.FIXED) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.STRING && targetType.typeId() == Type.TypeID.UUID) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.TIMESTAMP
                && targetType.typeId() == Type.TypeID.TIMESTAMP_NANO
                && ((Types.TimestampType) sourceType).shouldAdjustToUTC()
                        == ((Types.TimestampNanoType) targetType).shouldAdjustToUTC()) {
            return targetType;
        }
        return sourceType;
    }

    private static SecretRedactor buildConnectionRedactor(Map<String, ?> connectionConfig) {
        if (connectionConfig == null) {
            return SecretRedactor.empty();
        }
        Object ak = connectionConfig.get("accessKey");
        Object sk = connectionConfig.get("secretKey");
        return new SecretRedactor(
                Arrays.asList(ak == null ? null : ak.toString(), sk == null ? null : sk.toString()));
    }

    protected void executeCallbacks(List<MicroBatchCoordinator.CallbackReservation> reservations) {
        if (reservations == null || reservations.isEmpty()) {
            return;
        }
        synchronized (callbackExecutionLock) {
            for (MicroBatchCoordinator.CallbackReservation reservation : reservations) {
                try {
                    if (flushOffsetCallback == null) {
                        throw new IcebergConnectorException(
                                IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                                "flushOffsetCallback is not bound");
                    }
                    flushOffsetCallback.accept(reservation.getPayload());
                } catch (IcebergConnectorException e) {
                    recordStickyFailure(e);
                    throw e;
                } catch (Exception e) {
                    IcebergConnectorException wrapped =
                            new IcebergConnectorException(
                                    IcebergErrorCode.ICEBERG_OFFSET_CALLBACK_FAILED,
                                    "Failed to flush offset callback for lane '"
                                            + reservation.getSourceLane()
                                            + "': "
                                            + e.getMessage(),
                                    e,
                                    config == null ? null : config.getSecretRedactor());
                    recordStickyFailure(wrapped);
                    throw wrapped;
                }
            }
        }
    }

    private static List<MicroBatchCoordinator.CallbackReservation> mergeCallbacks(
            List<MicroBatchCoordinator.CallbackReservation> a,
            List<MicroBatchCoordinator.CallbackReservation> b) {
        if (a == null || a.isEmpty()) {
            return b == null ? Collections.emptyList() : b;
        }
        if (b == null || b.isEmpty()) {
            return a;
        }
        List<MicroBatchCoordinator.CallbackReservation> merged = new ArrayList<>(a.size() + b.size());
        merged.addAll(a);
        merged.addAll(b);
        return merged;
    }

    protected String normalizeSyncStage(Object rawStage) {
        String stage;
        if (rawStage instanceof String) {
            stage = (String) rawStage;
        } else if (rawStage instanceof Enum) {
            stage = ((Enum<?>) rawStage).name();
        } else {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Event syncStage must be INITIAL_SYNC or CDC, got: " + rawStage);
        }
        if (!"INITIAL_SYNC".equals(stage) && !"CDC".equals(stage)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Event syncStage must be INITIAL_SYNC or CDC, got: " + stage);
        }
        return stage;
    }

    protected String extractFirstSourceLane(Object nodeIds) {
        if (!(nodeIds instanceof List) || ((List<?>) nodeIds).isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                    "CDC event requires a non-empty nodeIds list");
        }
        Object first = ((List<?>) nodeIds).get(0);
        if (!(first instanceof String) || ((String) first).trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                    "CDC event requires a non-blank nodeIds[0]");
        }
        return ((String) first).trim();
    }

    protected IcebergConnectorException rejectBatch(
            TableIdentifier tableId, int batchSize, IcebergErrorCode code, String message) {
        return new IcebergConnectorException(code, message);
    }

    protected Object tableLock(TableIdentifier id) {
        return tableLocks.computeIfAbsent(id.toString(), k -> new Object());
    }

    protected void recordStickyFailure(Throwable failure) {
        if (failure != null) {
            stickyFailure.compareAndSet(null, failure);
        }
    }

    protected void checkStickyFailure() {
        Throwable prev = stickyFailure.get();
        if (prev != null) {
            if (prev instanceof IcebergConnectorException) {
                throw (IcebergConnectorException) prev;
            }
            if (prev instanceof RuntimeException) {
                throw (RuntimeException) prev;
            }
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_WRITE_FAILED,
                    "Connector is in sticky failed state: " + prev.getMessage(),
                    prev,
                    config == null ? null : config.getSecretRedactor());
        }
    }

    protected static final class PrimaryKeyResolution {
        final Set<String> names;
        final Set<Integer> ids;

        PrimaryKeyResolution(Set<String> names, Set<Integer> ids) {
            this.names = names;
            this.ids = ids;
        }
    }

    protected static final class BatchMetadata {
        final boolean cdc;
        final Set<String> sourceLanes;
        final Set<String> primaryKeyNames;
        final Set<Integer> primaryKeyFieldIds;

        BatchMetadata(
                boolean cdc,
                Set<String> sourceLanes,
                Set<String> primaryKeyNames,
                Set<Integer> primaryKeyFieldIds) {
            this.cdc = cdc;
            this.sourceLanes = sourceLanes;
            this.primaryKeyNames = primaryKeyNames;
            this.primaryKeyFieldIds = primaryKeyFieldIds;
        }
    }
}
