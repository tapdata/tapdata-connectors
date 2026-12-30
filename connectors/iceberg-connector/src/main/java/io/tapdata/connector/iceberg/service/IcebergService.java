package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.catalog.CatalogConfig;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.catalog.CatalogProvider;
import io.tapdata.connector.iceberg.catalog.CatalogProviderFactory;
import io.tapdata.connector.iceberg.commit.CommitCoordinator;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.CommitTrigger;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import io.tapdata.connector.iceberg.schema.OperationMarkerColumn;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.connector.iceberg.schema.WriteAdmissionValidator;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.table.TableResolver;
import io.tapdata.connector.iceberg.write.EventRecordWriter;
import io.tapdata.connector.iceberg.write.SyncStage;
import io.tapdata.entity.event.control.ControlEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.logger.Log;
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
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.TypeUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Top-level facade for the Iceberg target connector.
 *
 * <p>Delegates batch admission to {@link WriteAdmissionValidator}, per-record conversion to
 * {@link EventRecordWriter}, per-table writer/commit sessions to {@link TableSessionManager},
 * offset callbacks to {@link OffsetCallbackDispatcher}, and timed flushes to
 * {@link TimedCommitScheduler}.
 */
public class IcebergService {

    private final TapConnectionContext connectionContext;
    private final Log log;
    private final AtomicReference<Throwable> stickyFailure = new AtomicReference<>();

    private IcebergConfig config;
    private WriteAdmissionValidator admissionValidator;
    private CatalogHandle catalogHandle;
    private TableResolver tableResolver;
    private CommitStateStore stateStore;
    private CommitCoordinator commitCoordinator;
    private MicroBatchCoordinator microBatchCoordinator;
    private StopController stopController;
    private TableSessionManager sessions;
    private OffsetCallbackDispatcher callbackDispatcher;
    private TimedCommitScheduler timedCommitScheduler;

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
        wireDependencies(config, catalogHandle, microBatchCoordinator, flushOffsetCallback);
        bindCommitComponents(stateStore, tableCommitter);
        startTimedCommitScheduler();
    }

    private void wireDependencies(
            IcebergConfig config,
            CatalogHandle catalogHandle,
            MicroBatchCoordinator microBatchCoordinator,
            Consumer<Object> flushOffsetCallback) {
        this.config = config;
        this.admissionValidator = new WriteAdmissionValidator(config);
        this.catalogHandle = catalogHandle;
        this.tableResolver = new TableResolver(catalogHandle, config, log);
        this.microBatchCoordinator = microBatchCoordinator;
        this.sessions = new TableSessionManager(config, microBatchCoordinator);
        this.callbackDispatcher =
                new OffsetCallbackDispatcher(
                        microBatchCoordinator,
                        flushOffsetCallback,
                        config.getSecretRedactor(),
                        this::recordStickyFailure);
        this.stopController =
                new StopController(
                        config.getWriteOptions().getStopTimeoutSeconds(),
                        config.getSecretRedactor());
    }

    public void start() throws Exception {
        IcebergConfig.checkJavaVersion();
        IcebergConfig parsed =
                IcebergConfig.fromMaps(
                        connectionContext.getConnectionConfig(),
                        connectionContext.getNodeConfig(),
                        connectionContext.getTableNodeConfig());
        CatalogProvider provider = CatalogProviderFactory.create(parsed.getCatalogType());
        CatalogHandle handle = provider.create(CatalogConfig.from(parsed));
        wireDependencies(
                parsed,
                handle,
                new MicroBatchCoordinator(
                        parsed.getWriteOptions().getMicroBatchMaxRecords(),
                        parsed.getWriteOptions().getCommitIntervalMs()),
                connectionContext.getFlushOffsetCallback());
        if (connectionContext instanceof TapConnectorContext) {
            bindStateStore(((TapConnectorContext) connectionContext).getStateMap());
        }
        startTimedCommitScheduler();
    }

    protected synchronized void bindStateStore(KVMap<Object> stateMap) {
        if (this.stateStore != null || stateMap == null) {
            return;
        }
        CommitStateStore store = new CommitStateStore(stateMap);
        String commitUser = store.commitUser();
        bindCommitComponents(store, new TableCommitter(new CommitPlanner(commitUser), commitUser));
    }

    private void bindCommitComponents(CommitStateStore store, TableCommitter committer) {
        this.stateStore = store;
        this.commitCoordinator =
                new CommitCoordinator(
                        committer,
                        store,
                        config.getWriteOptions().getCommitTimeoutMs(),
                        log,
                        config.getSecretRedactor());
        if (sessions != null) {
            sessions.bindCommitter(store, commitCoordinator);
        }
    }

    public void stop() throws Exception {
        if (stopController == null) {
            shutdownTimedCommitScheduler();
            if (sessions != null) {
                sessions.abortAllQuietly();
            }
            if (commitCoordinator != null) {
                commitCoordinator.shutdown();
            }
            if (catalogHandle != null) {
                catalogHandle.close();
            }
            return;
        }
        stopController.executeStop(
                () -> {
                    shutdownTimedCommitScheduler();
                    sessions.flushAllOpenTables(CommitTrigger.FINAL, callbackDispatcher);
                },
                sessions::abortAllQuietly,
                () -> {
                    if (commitCoordinator != null) {
                        commitCoordinator.shutdown();
                    }
                },
                catalogHandle);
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
        SecretRedactor fallbackRedactor =
                buildConnectionRedactor(connectionContext.getConnectionConfig());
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
                    new TestItem(
                            "Configuration",
                            TestItem.RESULT_FAILED,
                            fallbackRedactor.redact(e.getMessage())));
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
            result.add(TapSchemaMapper.toTapTable(id.name(), tableResolver.loadForDiscovery(id)));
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
        bindContextIfNeeded(connectorContext);
        if (events == null || events.isEmpty()) {
            return new WriteListResult<>();
        }
        TableIdentifier id = tableResolver.identifierOf(tapTable.getName());
        List<MicroBatchCoordinator.CallbackReservation> readyCallbacks = new ArrayList<>();
        WriteListResult<TapRecordEvent> result = new WriteListResult<>();

        synchronized (sessions.lockFor(id)) {
            checkStickyFailure();
            try {
                TableHandle tableHandle = tableResolver.load(id);
                sessions.ensureRecoveredLocked(tableHandle);
                sessions.ensureV1MarkerColumnsLocked(tableHandle, tapTable);
                WriteAdmissionValidator.BatchMetadata meta =
                        admissionValidator.validate(
                                events, tapTable, tableHandle, callbackDispatcher.isBound());
                SyncStage stage = meta.isCdc() ? SyncStage.CDC : SyncStage.INITIAL_SYNC;

                TableSessionManager.OpenTableWriter writerCtx =
                        sessions.getOrCreateWriterLocked(
                                tableHandle, stage, meta.getPrimaryKeyFieldIds(), readyCallbacks);
                EventRecordWriter recordWriter = newRecordWriter(tableHandle, meta);
                EventRecordWriter.Counts counts = new EventRecordWriter.Counts();

                for (TapRecordEvent event : events) {
                    if (writerCtx.strategy.requiresRollBeforeNextWrite()) {
                        readyCallbacks.addAll(rollSegment(id, meta, counts));
                        writerCtx =
                                sessions.getOrCreateWriterLocked(
                                        tableHandle, stage, meta.getPrimaryKeyFieldIds(), readyCallbacks);
                    }
                    if (!meta.isCdc()) {
                        recordWriter.writeInitial(event, writerCtx.strategy, counts);
                        continue;
                    }
                    EventRecordWriter.CdcResult outcome =
                            recordWriter.writeCdc(
                                    event,
                                    writerCtx.strategy,
                                    meta.getPrimaryKeyNames(),
                                    counts);
                    if (outcome == EventRecordWriter.CdcResult.ROLL_REQUIRED) {
                        readyCallbacks.addAll(rollSegment(id, meta, counts));
                        writerCtx =
                                sessions.getOrCreateWriterLocked(
                                        tableHandle, stage, meta.getPrimaryKeyFieldIds(), readyCallbacks);
                        recordWriter.writePendingInsert(writerCtx.strategy, counts);
                    }
                    writerCtx.recordOffset(event);
                }

                result.incrementInserted(counts.inserted);
                result.incrementModified(counts.updated);
                result.incrementRemove(counts.deleted);
                readyCallbacks.addAll(settleBatch(id, events, tapTable.getName(), meta, counts));
            } catch (IOException e) {
                IcebergConnectorException wrapped =
                        new IcebergConnectorException(
                                IcebergErrorCode.ICEBERG_WRITE_FAILED,
                                "Failed writing Iceberg data files for table " + id + ": " + e.getMessage(),
                                e,
                                config.getSecretRedactor());
                failBatch(id, events, wrapped);
                throw wrapped;
            } catch (IcebergConnectorException e) {
                failBatch(id, events, e);
                throw e;
            } catch (RuntimeException e) {
                failBatch(id, events, e);
                throw e;
            }
        }

        callbackDispatcher.dispatch(readyCallbacks);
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
        synchronized (sessions.lockFor(id)) {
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
        List<MicroBatchCoordinator.CallbackReservation> readyCallbacks;
        synchronized (sessions.lockFor(id)) {
            checkStickyFailure();
            try {
                readyCallbacks = sessions.commitLocked(id, CommitTrigger.DDL);
                tableResolver.drop(id, true);
                sessions.evictTable(id);
            } catch (Exception e) {
                throw failTableOperation(id, "dropTable", e);
            }
        }
        callbackDispatcher.dispatch(readyCallbacks);
    }

    public void clearTable(TapConnectorContext connectorContext, TapClearTableEvent event)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("clearTable");
        bindContextIfNeeded(connectorContext);
        TableIdentifier id = tableResolver.identifierOf(event.getTableId());
        List<MicroBatchCoordinator.CallbackReservation> readyCallbacks;
        synchronized (sessions.lockFor(id)) {
            checkStickyFailure();
            try {
                readyCallbacks = sessions.commitLocked(id, CommitTrigger.DDL);
                TableHandle handle = tableResolver.load(id);
                handle.table().refresh();
                handle.table()
                        .newDelete()
                        .deleteFromRowFilter(Expressions.alwaysTrue())
                        .commit();
            } catch (Exception e) {
                throw failTableOperation(id, "clearTable", e);
            }
        }
        callbackDispatcher.dispatch(readyCallbacks);
    }

    public void createIndex(
            TapConnectorContext connectorContext, TapTable table, TapCreateIndexEvent event) {
        // Explicitly accepted and ignored (no-op)
    }

    public void processControl(TapConnectorContext connectorContext, ControlEvent controlEvent)
            throws Exception {
        checkStickyFailure();
        ensureAccepting("processControl");
        if (connectorContext != null && callbackDispatcher != null) {
            callbackDispatcher.bindCallbackIfAbsent(connectorContext.getFlushOffsetCallback());
        }
        if (!(controlEvent instanceof HeartbeatEvent)) {
            return;
        }
        try {
            callbackDispatcher.handleHeartbeat((HeartbeatEvent) controlEvent);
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
                            config.getSecretRedactor());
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
        List<MicroBatchCoordinator.CallbackReservation> ready;
        synchronized (sessions.lockFor(id)) {
            checkStickyFailure();
            try {
                ready = sessions.commitLocked(id, CommitTrigger.FINAL);
            } catch (Exception e) {
                throw failTableOperation(id, "afterInitialSync", e);
            }
        }
        callbackDispatcher.dispatch(ready);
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

    private void startTimedCommitScheduler() {
        if (microBatchCoordinator == null || timedCommitScheduler != null) {
            return;
        }
        timedCommitScheduler =
                new TimedCommitScheduler(
                        config.getWriteOptions().getCommitIntervalMs(),
                        () -> stickyFailure.get() == null && !stopController.isStopping(),
                        () -> sessions.commitDueTables(callbackDispatcher),
                        this::onTimedCommitFailure);
        timedCommitScheduler.start();
    }

    private void shutdownTimedCommitScheduler() {
        if (timedCommitScheduler != null) {
            timedCommitScheduler.shutdown();
            timedCommitScheduler = null;
        }
    }

    private void onTimedCommitFailure(Exception e) {
        IcebergErrorCode code =
                e instanceof IcebergConnectorException
                        ? ((IcebergConnectorException) e).getErrorCode()
                        : IcebergErrorCode.ICEBERG_COMMIT_FAILED;
        IcebergConnectorException wrapped =
                e instanceof IcebergConnectorException
                        ? (IcebergConnectorException) e
                        : new IcebergConnectorException(
                                code,
                                "Background timed commit failed: " + e.getMessage(),
                                e,
                                config.getSecretRedactor());
        if (code != IcebergErrorCode.ICEBERG_COMMIT_FAILED
                && code != IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN) {
            logWriteRejected("_timed_commit", code, 0, wrapped.getMessage());
        }
        recordStickyFailure(wrapped);
    }

    private EventRecordWriter newRecordWriter(
            TableHandle tableHandle, WriteAdmissionValidator.BatchMetadata meta) {
        boolean rowLevelUpsert = tableHandle.formatVersion() >= 2 && meta.isCdc();
        Schema deleteSchema =
                rowLevelUpsert
                        ? TypeUtil.select(tableHandle.schema(), meta.getPrimaryKeyFieldIds())
                        : null;
        return new EventRecordWriter(
                tableHandle,
                rowLevelUpsert,
                deleteSchema,
                OperationMarkerColumn.systemColumns(config.getWriteOptions(), tableHandle.formatVersion()));
    }

    private List<MicroBatchCoordinator.CallbackReservation> rollSegment(
            TableIdentifier tableKey, WriteAdmissionValidator.BatchMetadata meta, EventRecordWriter.Counts counts)
            throws Exception {
        // A split PK change is counted only once, after its pending insert. Reserve offsets
        // for the full batch in settleBatch so no callback can acknowledge a partial event.
        if (meta.isCdc()) {
            microBatchCoordinator.acceptCdc(
                    tableKey, counts.written, meta.getSourceLanes(), System.currentTimeMillis());
        } else {
            microBatchCoordinator.acceptInitial(tableKey, counts.written);
        }
        counts.written = 0;
        return sessions.commitLocked(tableKey, CommitTrigger.SIZE);
    }

    private List<MicroBatchCoordinator.CallbackReservation> settleBatch(
            TableIdentifier tableKey,
            List<TapRecordEvent> events,
            String tableName,
            WriteAdmissionValidator.BatchMetadata meta,
            EventRecordWriter.Counts counts)
            throws Exception {
        if (!meta.isCdc()) {
            if (microBatchCoordinator.acceptInitial(tableKey, counts.written)) {
                return sessions.commitLocked(tableKey, CommitTrigger.SIZE);
            }
            return Collections.emptyList();
        }
        MicroBatchCoordinator.Decision decision = microBatchCoordinator.acceptCdc(
                tableKey, counts.written, meta.getSourceLanes(), System.currentTimeMillis());
        callbackDispatcher.reserveCdcOffsets(events, tableName);
        if (decision.shouldCommit()) {
            CommitTrigger trigger = decision.isBySize() ? CommitTrigger.SIZE : CommitTrigger.TIME;
            return sessions.commitLocked(tableKey, trigger);
        }
        return Collections.emptyList();
    }

    private void failBatch(TableIdentifier tableKey, List<TapRecordEvent> events, Exception e) {
        sessions.abortQuietly(tableKey);
        IcebergErrorCode code =
                e instanceof IcebergConnectorException
                        ? ((IcebergConnectorException) e).getErrorCode()
                        : IcebergErrorCode.ICEBERG_WRITE_FAILED;
        if (code != IcebergErrorCode.ICEBERG_COMMIT_FAILED
                && code != IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN) {
            logWriteRejected(tableKey.toString(), code, events.size(), e.getMessage());
        }
        recordStickyFailure(e);
    }

    private IcebergConnectorException failTableOperation(
            TableIdentifier tableKey, String operation, Exception e) {
        sessions.abortQuietly(tableKey);
        SecretRedactor redactor =
                config == null ? SecretRedactor.empty() : config.getSecretRedactor();
        IcebergConnectorException wrapped;
        if (e instanceof IcebergConnectorException) {
            wrapped = (IcebergConnectorException) e;
        } else if (e instanceof CommitStateUnknownException) {
            wrapped =
                    new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN,
                            "Commit outcome unknown during "
                                    + operation
                                    + " on table "
                                    + tableKey
                                    + ": "
                                    + e.getMessage(),
                            e,
                            redactor);
        } else if (e instanceof CommitFailedException
                || e instanceof ValidationException
                || e instanceof AlreadyExistsException
                || e instanceof NoSuchTableException
                || e instanceof RuntimeIOException) {
            wrapped =
                    new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_COMMIT_FAILED,
                            "Commit failed during "
                                    + operation
                                    + " on table "
                                    + tableKey
                                    + ": "
                                    + e.getMessage(),
                            e,
                            redactor);
        } else {
            wrapped =
                    new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_WRITE_FAILED,
                            "Failed executing "
                                    + operation
                                    + " on table "
                                    + tableKey
                                    + ": "
                                    + e.getMessage(),
                            e,
                            redactor);
        }
        IcebergErrorCode code = wrapped.getErrorCode();
        if (code != IcebergErrorCode.ICEBERG_COMMIT_FAILED
                && code != IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN) {
            logWriteRejected(tableKey.toString(), code, 0, wrapped.getMessage());
        } else if (!(e instanceof IcebergConnectorException) && log != null) {
            log.error(
                    "event=iceberg_commit_failure table={} seq=-1 errorCode={} message={}",
                    tableKey,
                    code.name(),
                    redactor.redact(wrapped.getMessage() == null ? "" : wrapped.getMessage()));
        }
        recordStickyFailure(wrapped);
        return wrapped;
    }

    private void bindContextIfNeeded(TapConnectorContext connectorContext) {
        if (connectorContext != null) {
            if (callbackDispatcher != null) {
                callbackDispatcher.bindCallbackIfAbsent(connectorContext.getFlushOffsetCallback());
            }
            bindStateStore(connectorContext.getStateMap());
        }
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

    private static SecretRedactor buildConnectionRedactor(Map<String, ?> connectionConfig) {
        if (connectionConfig == null) {
            return SecretRedactor.empty();
        }
        Object ak = connectionConfig.get("accessKey");
        Object sk = connectionConfig.get("secretKey");
        return new SecretRedactor(
                Arrays.asList(ak == null ? null : ak.toString(), sk == null ? null : sk.toString()));
    }
}
