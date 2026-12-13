package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.catalog.CatalogConfig;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.catalog.CatalogProvider;
import io.tapdata.connector.iceberg.catalog.CatalogProviderFactory;
import io.tapdata.connector.iceberg.commit.CommitCoordinator;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.record.RowMapper;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.connector.iceberg.schema.TapTypeMapper;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.table.TableResolver;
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
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Core orchestration service for the Iceberg target connector.
 *
 * <p>Phase 2 skeleton (T018): per-table locks, 6-point batch admission validation, sticky failure
 * barrier, lock-free ordered {@code flushOffsetCallback} execution, {@code processControl}
 * (Heartbeat barrier), and explicit field DDL interception.
 */
public class IcebergService {

    private final TapConnectionContext connectionContext;
    private final Log log;
    private final RowMapper rowMapper = new RowMapper();
    private final ConcurrentHashMap<String, Object> tableLocks = new ConcurrentHashMap<>();
    private final Object callbackExecutionLock = new Object();
    private final AtomicReference<Throwable> stickyFailure = new AtomicReference<>();

    private IcebergConfig config;
    private CatalogHandle catalogHandle;
    private TableResolver tableResolver;
    private CommitStateStore stateStore;
    private TableCommitter tableCommitter;
    private CommitCoordinator commitCoordinator;
    private MicroBatchCoordinator microBatchCoordinator;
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
        this.flushOffsetCallback = flushOffsetCallback;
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
        if (connectionContext instanceof TapConnectorContext) {
            bindStateStore(((TapConnectorContext) connectionContext).getStateMap());
        }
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
    }

    public void stop() throws Exception {
        if (commitCoordinator != null) {
            commitCoordinator.shutdown();
        }
        if (catalogHandle != null) {
            catalogHandle.close();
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
        IcebergConfig testConfig =
                IcebergConfig.fromMaps(
                        connectionContext.getConnectionConfig(),
                        connectionContext.getNodeConfig(),
                        connectionContext.getTableNodeConfig());
        CatalogProvider provider = CatalogProviderFactory.create(testConfig.getCatalogType());
        try {
            provider.testConnection(CatalogConfig.from(testConfig));
            consumer.accept(new TestItem("Catalog Connection", TestItem.RESULT_SUCCESSFULLY, null));
        } catch (IcebergConnectorException e) {
            consumer.accept(new TestItem("Catalog Connection", TestItem.RESULT_FAILED, e.getMessage()));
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
        Object lock = tableLock(id);
        synchronized (lock) {
            checkStickyFailure();
            try {
                TableHandle tableHandle = tableResolver.load(id);
                validateBatchAdmission(events, tapTable, tableHandle);
                throw new UnsupportedOperationException("Write strategies implemented in Phase 3-5");
            } catch (RuntimeException e) {
                recordStickyFailure(e);
                throw e;
            }
        }
    }

    public CreateTableOptions createTable(
            TapConnectorContext connectorContext, TapCreateTableEvent event) throws Exception {
        checkStickyFailure();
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
        TableIdentifier id = tableResolver.identifierOf(event.getTableId());
        synchronized (tableLock(id)) {
            tableResolver.drop(id, true);
            if (microBatchCoordinator != null) {
                microBatchCoordinator.removeTable(id.toString());
            }
            if (stateStore != null) {
                stateStore.clearTableState(id);
            }
        }
    }

    public void clearTable(TapConnectorContext connectorContext, TapClearTableEvent event)
            throws Exception {
        checkStickyFailure();
        TableIdentifier id = tableResolver.identifierOf(event.getTableId());
        synchronized (tableLock(id)) {
            TableHandle handle = tableResolver.load(id);
            handle.table()
                    .newDelete()
                    .deleteFromRowFilter(org.apache.iceberg.expressions.Expressions.alwaysTrue())
                    .commit();
        }
    }

    public void createIndex(
            TapConnectorContext connectorContext, TapTable table, TapCreateIndexEvent event) {
        // Explicitly accepted and ignored (no-op)
    }

    public void processControl(TapConnectorContext connectorContext, ControlEvent controlEvent)
            throws Exception {
        checkStickyFailure();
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
            recordStickyFailure(e);
            throw e;
        }
    }

    public void afterInitialSync(TapConnectorContext connectorContext, TapTable table)
            throws Exception {
        checkStickyFailure();
        // Completed in Phase 3
    }

    public void handleUnsupportedDdl(TapConnectorContext connectorContext, TapDDLEvent event) {
        String eventName = event == null ? "null" : event.getClass().getSimpleName();
        String tableId = event == null ? "unknown" : String.valueOf(event.getTableId());
        IcebergConnectorException failure =
                new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_DDL_UNSUPPORTED,
                        "Unsupported DDL event '" + eventName + "' on table '" + tableId + "'");
        recordStickyFailure(failure);
        throw failure;
    }

    /**
     * 6-point batch admission validation (contracts/engine-capabilities.md).
     */
    protected BatchMetadata validateBatchAdmission(
            List<TapRecordEvent> events, TapTable tapTable, TableHandle tableHandle) {
        String expectedTable = tapTable.getName();
        int formatVersion = tableHandle.formatVersion();
        TableSettings settings = config.tableSettingsFor(expectedTable);

        // 5. Primary key validation (non-empty & valid primitive non-float/double)
        Set<String> pkNames = resolveAndValidatePrimaryKeys(tableHandle, tapTable, settings);

        // 6. Write schema compatibility check (TypeUtil.validateWriteSchema)
        validateWriteSchemaCompatibility(tapTable, tableHandle, settings);

        Boolean isCdc = null;
        Set<String> sourceLanes = new LinkedHashSet<>();

        for (TapRecordEvent event : events) {
            // 1. Single physical table per batch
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

            // 2. No mixed sync stages
            Map<String, Object> info = event.getInfo();
            String stage = normalizeSyncStage(info == null ? null : info.get(TapRecordEvent.INFO_KEY_SYNC_STAGE));
            boolean eventCdc = "CDC".equals(stage);
            if (isCdc != null && isCdc != eventCdc) {
                throw rejectBatch(
                        tableHandle.id(),
                        events.size(),
                        IcebergErrorCode.ICEBERG_BATCH_INVALID,
                        "Batch mixes INITIAL_SYNC and CDC events");
            }
            isCdc = eventCdc;

            // 3. CDC metadata & offset callback checks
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

            // 4. Image completeness checks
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
                    for (String pk : pkNames) {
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

        return new BatchMetadata(Boolean.TRUE.equals(isCdc), sourceLanes, pkNames);
    }

    protected Set<String> resolveAndValidatePrimaryKeys(
            TableHandle tableHandle, TapTable tapTable, TableSettings settings) {
        Set<String> pks = new LinkedHashSet<>(tableHandle.identifierFields());
        if (pks.isEmpty() && settings != null && !settings.getPrimaryKeys().isEmpty()) {
            pks.addAll(settings.getPrimaryKeys());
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
            TapSchemaMapper.validatePartitionSourcesSubsetOfPrimaryKeys(schema, tableHandle.spec(), pkIds);
        }
        return pks;
    }

    private void validateWriteSchemaCompatibility(
            TapTable tapTable, TableHandle tableHandle, TableSettings settings) {
        if (tapTable == null || tapTable.getNameFieldMap() == null || tapTable.getNameFieldMap().isEmpty()) {
            return;
        }
        try {
            Schema tableSchema = tableHandle.schema();
            TypeUtil.validateWriteSchema(tableSchema, tableSchema, true, true);
        } catch (IllegalArgumentException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Write schema incompatible with target table " + tableHandle.id() + ": " + e.getMessage(),
                    e);
        }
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
        if (log != null) {
            log.warn(
                    "event=iceberg_write_rejected table={} errorCode={} batchSize={}",
                    tableId,
                    code.name(),
                    batchSize);
        }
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

    protected RowMapper getRowMapper() {
        return rowMapper;
    }

    protected IcebergConfig getConfig() {
        return config;
    }

    protected TableResolver getTableResolver() {
        return tableResolver;
    }

    protected CommitStateStore getStateStore() {
        return stateStore;
    }

    protected CommitCoordinator getCommitCoordinator() {
        return commitCoordinator;
    }

    protected MicroBatchCoordinator getMicroBatchCoordinator() {
        return microBatchCoordinator;
    }

    protected static final class BatchMetadata {
        final boolean cdc;
        final Set<String> sourceLanes;
        final Set<String> primaryKeyNames;

        BatchMetadata(boolean cdc, Set<String> sourceLanes, Set<String> primaryKeyNames) {
            this.cdc = cdc;
            this.sourceLanes = sourceLanes;
            this.primaryKeyNames = primaryKeyNames;
        }
    }
}
