package io.tapdata.connector.doris;

import io.tapdata.common.CommonDbConnector;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.ddl.DorisDDLSqlGenerator;
import io.tapdata.connector.doris.streamload.DorisStreamLoader;
import io.tapdata.connector.doris.streamload.DorisWriteCoordinator;
import io.tapdata.connector.doris.streamload.DorisWriteStats;
import io.tapdata.connector.doris.streamload.DorisTableType;
import io.tapdata.connector.doris.streamload.HttpUtil;
import io.tapdata.connector.mysql.bean.MysqlColumn;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.table.*;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.*;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.simplify.pretty.BiClassHandlers;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.kit.EmptyKit;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.impl.client.CloseableHttpClient;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * @author jarad
 * @date 7/14/22
 */
@TapConnectorClass("spec_doris.json")
public class DorisConnector extends CommonDbConnector {

    private DorisJdbcContext dorisJdbcContext;
    private DorisConfig dorisConfig;
    private final DorisWriteStats writeStats = new DorisWriteStats();
    private DorisWriteCoordinator coordinator = new DorisWriteCoordinator();
    private volatile boolean stopped;
    private TapConnectorContext bufferedContext;
    // Only the unbuffered path has per-call mutable state and needs a loader per thread.
    private static final long SHARED_BUFFER = 0L;
    private final Map<Long, DorisStreamLoader> dorisStreamLoaderMap = new ConcurrentHashMap<>();

    @Override
    public void onStart(TapConnectionContext tapConnectionContext) {
        this.dorisConfig = new DorisConfig().load(tapConnectionContext.getConnectionConfig());
        isConnectorStarted(tapConnectionContext, connectorContext -> {
            dorisConfig.load(connectorContext.getNodeConfig());
            dorisConfig.setTableConfig(tapConnectionContext.getTableNodeConfig());
        });
        dorisJdbcContext = new DorisJdbcContext(dorisConfig);
        coordinator = new DorisWriteCoordinator();
        stopped = false;

        if (tapConnectionContext instanceof TapConnectorContext) {
            ddlSqlGenerator = new DorisDDLSqlGenerator();
        }
        tapLogger = tapConnectionContext.getLog();
        bufferedContext = tapConnectionContext instanceof TapConnectorContext && tapConnectionContext.getFlushOffsetCallback() != null
                ? (TapConnectorContext) tapConnectionContext : null;
        commonDbConfig = dorisConfig;
        jdbcContext = dorisJdbcContext;
        commonSqlMaker = new DorisSqlMaker();
        commonSqlMaker.applyDefault(commonDbConfig.getApplyDefault());
        exceptionCollector = new DorisExceptionCollector();
        fieldDDLHandlers = new BiClassHandlers<>();
        fieldDDLHandlers.register(TapNewFieldEvent.class, this::newField);
        fieldDDLHandlers.register(TapAlterFieldAttributesEvent.class, this::alterFieldAttr);
        fieldDDLHandlers.register(TapAlterFieldNameEvent.class, this::alterFieldName);
        fieldDDLHandlers.register(TapDropFieldEvent.class, this::dropField);
    }


    @Override
    public ConnectionOptions connectionTest(TapConnectionContext connectionContext, Consumer<TestItem> consumer) {
        dorisConfig = new DorisConfig().load(connectionContext.getConnectionConfig());
        ConnectionOptions connectionOptions = ConnectionOptions.create();
        connectionOptions.connectionString(dorisConfig.getConnectionString());
        try (
                DorisTest dorisTest = new DorisTest(dorisConfig, consumer)
        ) {
            dorisTest.testOneByOne();
            return connectionOptions;
        }
    }

    @Override
    public void registerCapabilities(ConnectorFunctions connectorFunctions, TapCodecsRegistry codecRegistry) {

        connectorFunctions.supportBatchCount(this::batchCount);
        connectorFunctions.supportBatchRead(this::batchReadWithoutOffset);
        connectorFunctions.supportQueryByAdvanceFilter(this::queryByAdvanceFilterWithOffset);
        connectorFunctions.supportCountByPartitionFilterFunction(this::countByAdvanceFilter);
        connectorFunctions.supportWriteRecord(this::writeRecord);
        connectorFunctions.supportProcessControlFunction((context, event) -> {
            if (event instanceof HeartbeatEvent) {
                coordinator.control((HeartbeatEvent) event, context.getFlushOffsetCallback());
            }
        });
        connectorFunctions.supportCreateTableV2(this::createDorisTable);
        connectorFunctions.supportClearTable((context, event) -> {
            drainPending();
            clearTable(context, event);
        });
        connectorFunctions.supportDropTable((context, event) -> {
            drainPending();
            dropTable(context, event);
        });
        connectorFunctions.supportQueryByFilter(this::queryByFilter);
        connectorFunctions.supportExecuteCommandFunction(this::executeCommand);

        codecRegistry.registerFromTapValue(TapRawValue.class, "text", tapRawValue -> {
            if (tapRawValue != null && tapRawValue.getValue() != null)
                return toJson(tapRawValue.getValue());
            return "null";
        });
        codecRegistry.registerFromTapValue(TapMapValue.class, "text", tapMapValue -> {
            if (tapMapValue != null && tapMapValue.getValue() != null)
                return toJson(tapMapValue.getValue());
            return "null";
        });
        codecRegistry.registerFromTapValue(TapArrayValue.class, "text", tapValue -> {
            if (tapValue != null && tapValue.getValue() != null)
                return toJson(tapValue.getValue());
            return "null";
        });
        codecRegistry.registerFromTapValue(TapBooleanValue.class, "boolean", tapValue -> {
            if (tapValue != null) {
                Boolean value = tapValue.getValue();
                if (value != null && value) {
                    return 1;
                }
            }
            return 0;
        });
        codecRegistry.registerFromTapValue(TapBinaryValue.class, "text", tapValue -> {
            if (tapValue != null && tapValue.getValue() != null && tapValue.getValue().getValue() != null)
                return toJson(tapValue.getValue().getValue());
            return "null";
        });

        //TapTimeValue, TapDateTimeValue and TapDateValue's value is DateTime, need convert into Date object.
        codecRegistry.registerFromTapValue(TapTimeValue.class, "varchar(10)", tapValue -> {
            if (tapValue != null && tapValue.getValue() != null) {
                return tapValue.getValue().toTimeStr();
            }
            return "null";
        });
        codecRegistry.registerFromTapValue(TapYearValue.class, TapValue::getOriginValue);
        codecRegistry.registerFromTapValue(TapDateTimeValue.class, tapDateTimeValue -> {
            if (dorisConfig.getOldVersionTimezone()) {
                return tapDateTimeValue.getValue().toTimestamp();
            } else {
                return tapDateTimeValue.getValue().toInstant().atZone(dorisConfig.getZoneId()).toLocalDateTime();
            }
        });
        codecRegistry.registerFromTapValue(TapDateValue.class, tapDateValue -> tapDateValue.getValue().toSqlDate());
        connectorFunctions.supportErrorHandleFunction(this::errorHandle);
        connectorFunctions.supportGetTableInfoFunction(this::getTableInfo);
        connectorFunctions.supportNewFieldFunction(this::fieldDDLHandler);
        connectorFunctions.supportAlterFieldNameFunction(this::fieldDDLHandler);
        connectorFunctions.supportAlterFieldAttributesFunction(this::fieldDDLHandler);
        connectorFunctions.supportDropFieldFunction(this::fieldDDLHandler);

    }

    protected RetryOptions errorHandle(TapConnectionContext tapConnectionContext, PDKMethod pdkMethod, Throwable throwable) {
        RetryOptions retryOptions = RetryOptions.create();
        if (DorisExceptionCollector.isRetryableWrite(throwable)) retryOptions.needRetry(true);
        return retryOptions;
    }

    public DorisStreamLoader getDorisStreamLoader() {
        long loaderKey = bufferedContext == null ? Thread.currentThread().getId() : SHARED_BUFFER;
        if (stopped) throw new IllegalStateException("Doris connector stopped");
        DorisStreamLoader loader = dorisStreamLoaderMap.get(loaderKey);
        if (loader != null) return loader;
        // Serialize creation with stop, never hold this lock during a Stream Load.
        synchronized (dorisStreamLoaderMap) {
            if (stopped) throw new IllegalStateException("Doris connector stopped");
            loader = dorisStreamLoaderMap.get(loaderKey);
            if (loader != null) return loader;
            DorisJdbcContext context = dorisJdbcContext == null ? new DorisJdbcContext(dorisConfig) : dorisJdbcContext;
            CloseableHttpClient httpClient = Boolean.TRUE.equals(dorisConfig.getUseHTTPS())
                    ? HttpUtil.generationHttpClient() : new HttpUtil().getHttpClient();
            loader = new DorisStreamLoader(context, httpClient, tapLogger, writeStats, coordinator);
            if (bufferedContext != null) loader.enableBuffer(bufferedContext);
            dorisStreamLoaderMap.put(loaderKey, loader);
            return loader;
        }
    }

    private void writeRecord(TapConnectorContext connectorContext, List<TapRecordEvent> tapRecordEvents, TapTable tapTable, Consumer<WriteListResult<TapRecordEvent>> writeListResultConsumer) throws Throwable {
        try {
            getDorisStreamLoader().writeRecord(tapRecordEvents, tapTable, writeListResultConsumer);
        } catch (Throwable t) {
            // A buffered loader still owns rows acknowledged by earlier engine calls.
            if (bufferedContext == null) {
                DorisStreamLoader loader = dorisStreamLoaderMap.remove(Thread.currentThread().getId());
                if (loader != null) loader.shutdown();
            }
            exceptionCollector.collectWritePrivileges("writeRecord", Collections.emptyList(), t);
            throw t;
        }
    }

    private void drainPending() {
        dorisStreamLoaderMap.values().forEach(DorisStreamLoader::drain);
    }

    protected CreateTableOptions createDorisTable(TapConnectorContext connectorContext, TapCreateTableEvent createTableEvent) throws SQLException {
        drainPending();
        TapTable tapTable = createTableEvent.getTable();
        CreateTableOptions createTableOptions = new CreateTableOptions();
        if (jdbcContext.queryAllTables(Collections.singletonList(tapTable.getId())).size() > 0) {
            createTableOptions.setTableExists(true);
            return createTableOptions;
        }
        createTableOptions.setTableExists(false);
        String createTableSql = buildCreateTableSql(tapTable);
        try {
            tapLogger.info("Create table sql: [{}]", createTableSql);
            if (StringUtils.isNotEmpty(tapTable.getComment())) {
                executeCommentDdl(createTableSql, tapTable.getComment());
            } else {
                dorisJdbcContext.execute(createTableSql);
            }
            return createTableOptions;
        } catch (Exception e) {
            exceptionCollector.collectWritePrivileges("createTable", Collections.emptyList(), e);
            throw new RuntimeException("Create Table " + tapTable.getId() + " Failed | Error: " + e.getMessage() + " | Sql: " + createTableSql, e);
        }
    }

    private void executeCommentDdl(String sql, String comment) throws SQLException {
        try (Connection connection = dorisJdbcContext.getConnection();
             Statement statement = connection.createStatement()) {
            String mode;
            String version;
            try (ResultSet result = statement.executeQuery("SELECT @@version_comment, @@sql_mode")) {
                if (!result.next() || result.getString(2) == null) {
                    throw new SQLException("Cannot determine Doris session settings for table comment");
                }
                version = result.getString(1);
                mode = result.getString(2);
            }
            long originalMode = mode.contains("NO_BACKSLASH_ESCAPES")
                    && StringUtils.containsAny(comment, "'\\\0\b\n\r\t\032") ? sqlModeMask(mode) : 0L;
            if (originalMode != 0) {
                setSqlMode(connection, originalMode & ~SqlMode.NO_BACKSLASH_ESCAPES.mask);
            }
            try {
                executeWithCommentParser(statement, sql, version);
                connection.commit();
            } finally {
                if (originalMode != 0) setSqlMode(connection, originalMode);
            }
        }
    }

    // Bit positions from Apache Doris SqlModeHelper. Composite modes are expanded by Doris.
    private enum SqlMode {
        DEFAULT(0), PIPES_AS_CONCAT(1), ANSI_QUOTES(2), IGNORE_SPACE(3), NOT_USED(4),
        ONLY_FULL_GROUP_BY(5), NO_UNSIGNED_SUBTRACTION(6), NO_DIR_IN_CREATE(7),
        ANSI(18), NO_AUTO_VALUE_ON_ZERO(19), NO_BACKSLASH_ESCAPES(20), STRICT_TRANS_TABLES(21),
        STRICT_ALL_TABLES(22), NO_ZERO_IN_DATE(23), NO_ZERO_DATE(24), INVALID_DATES(25),
        ERROR_FOR_DIVISION_BY_ZERO(26), TRADITIONAL(27), HIGH_NOT_PRECEDENCE(29),
        NO_ENGINE_SUBSTITUTION(30), PAD_CHAR_TO_FULL_LENGTH(31), TIME_TRUNCATE_FRACTIONAL(32),
        REAL_AS_FLOAT(34);

        private final long mask;

        SqlMode(int bit) {
            this.mask = 1L << bit;
        }
    }

    static long sqlModeMask(String mode) throws SQLException {
        long mask = 0;
        try {
            for (String name : mode.split(",")) {
                mask |= SqlMode.valueOf(name.trim()).mask;
            }
        } catch (IllegalArgumentException e) {
            throw new SQLException("Unrecognized Doris SQL mode, cannot safely restore the session", e);
        }
        return mask;
    }

    private void setSqlMode(Connection connection, long mode) throws SQLException {
        // Connector/J 8.0.33 binds strings as hex under NO_BACKSLASH_ESCAPES.
        // Doris 2.1 rejects hex in SET but accepts the numeric mode mask.
        try (PreparedStatement statement = connection.prepareStatement("SET SESSION sql_mode = ?")) {
            statement.setLong(1, mode);
            statement.execute();
        }
    }

    // Doris 2.1.0's Nereids parser silently drops table comments (apache/doris#31869).
    // Restore the original planner before returning the DDL connection to the pool.
    private void executeWithCommentParser(Statement statement, String sql, String version) throws SQLException {
        boolean switchPlanner = false;
        if (version != null && version.matches(".*\\bdoris-2\\.1\\.0\\b.*")) {
            try (ResultSet result = statement.executeQuery("SELECT @@enable_nereids_planner")) {
                switchPlanner = result.next() && result.getBoolean(1);
            }
        }
        if (!switchPlanner) {
            statement.execute(sql);
            return;
        }
        statement.execute("SET SESSION enable_nereids_planner = false");
        try {
            statement.execute(sql);
        } finally {
            statement.execute("SET SESSION enable_nereids_planner = true");
        }
    }

    /**
     * Build the CREATE TABLE sql for Doris, extracted for unit testability.
     * Only depends on {@link DorisConfig} and {@link DorisSqlMaker}, no JDBC involved.
     */
    String buildCreateTableSql(TapTable tapTable) {
        Collection<String> primaryKeys = tapTable.primaryKeys(true);
        DorisTableType uniqueType = DorisTableType.valueOf(dorisConfig.getUniqueKeyType(tapTable.getId()));
        StringBuilder stringBuilder = new StringBuilder();
        stringBuilder.append("CREATE TABLE IF NOT EXISTS ").append(getSchemaAndTable(tapTable.getId())).append("(");
        //generate column definition
        if (uniqueType == DorisTableType.Duplicate) {
            if (EmptyKit.isEmpty(primaryKeys)) {
                if (EmptyKit.isEmpty(dorisConfig.getDuplicateKey(tapTable.getId()))) {
                    stringBuilder.append(commonSqlMaker.buildColumnDefinition(tapTable, true));
                } else {
                    stringBuilder.append(((DorisSqlMaker) commonSqlMaker).buildColumnDefinitionByOrder(tapTable, dorisConfig.getDuplicateKey(tapTable.getId()), false));
                }
            } else {
                stringBuilder.append(((DorisSqlMaker) commonSqlMaker).buildColumnDefinitionByOrder(tapTable, primaryKeys, false));
            }
        } else {
            if (EmptyKit.isEmpty(primaryKeys)) {
                stringBuilder.append(commonSqlMaker.buildColumnDefinition(tapTable, true));
            } else {
                stringBuilder.append(((DorisSqlMaker) commonSqlMaker).buildColumnDefinitionByOrder(tapTable, primaryKeys, uniqueType == DorisTableType.Aggregate));
            }
        }
        //generate key definition
        stringBuilder.append(") ").append(uniqueType).append(" KEY (`");
        if (EmptyKit.isEmpty(primaryKeys)) {
            if (EmptyKit.isEmpty(dorisConfig.getDuplicateKey(tapTable.getId()))) {
                stringBuilder.append(String.join("`,`", tapTable.getNameFieldMap().keySet()));
            } else {
                stringBuilder.append(String.join("`,`", dorisConfig.getDuplicateKey(tapTable.getId())));
            }
        } else {
            stringBuilder.append(String.join("`,`", primaryKeys));
        }
        stringBuilder.append("`)");
        String comment = tapTable.getComment();
        if (EmptyKit.isNotEmpty(comment)) {
            stringBuilder.append(" COMMENT '").append(comment.replace("\\", "\\\\").replace("'", "\\'")
                    .replace("\0", "\\0").replace("\b", "\\b").replace("\n", "\\n")
                    .replace("\r", "\\r").replace("\t", "\\t").replace("\032", "\\Z")).append("'");
        }
        stringBuilder.append(" DISTRIBUTED BY HASH(`");
        //generate distributed key
        if (EmptyKit.isEmpty(dorisConfig.getDistributedKey(tapTable.getId()))) {
            if (EmptyKit.isEmpty(primaryKeys)) {
                stringBuilder.append(String.join("`,`", tapTable.getNameFieldMap().keySet()));
            } else {
                stringBuilder.append(String.join("`,`", primaryKeys));
            }
        } else {
            stringBuilder.append(String.join("`,`", dorisConfig.getDistributedKey(tapTable.getId())));
        }
        //generate bucket
        stringBuilder.append("`) BUCKETS ").append(dorisConfig.getBucket(tapTable.getId()));
        //generate properties: omit the whole PROPERTIES() clause when table properties are empty, otherwise Doris parses "PROPERTIES()" as a syntax error
        List<LinkedHashMap<String, String>> tableProperties = dorisConfig.getTableProperties(tapTable.getId());
        if (EmptyKit.isNotEmpty(tableProperties)) {
            stringBuilder.append(" PROPERTIES(");
            stringBuilder.append(tableProperties.stream().map(v -> "\"" + v.get("propKey") + "\"=\"" + v.get("propValue") + "\"").collect(Collectors.joining(", ")));
            stringBuilder.append(")");
        }
        return stringBuilder.toString();
    }

//    @Override
//    protected CreateTableOptions createTableV2(TapConnectorContext connectorContext, TapCreateTableEvent createTableEvent) throws SQLException {
//        TapTable tapTable = createTableEvent.getTable();
//        CreateTableOptions createTableOptions = new CreateTableOptions();
//        if (jdbcContext.queryAllTables(Collections.singletonList(tapTable.getId())).size() > 0) {
//            createTableOptions.setTableExists(true);
//            return createTableOptions;
//        }
//        String sql;
//        Collection<String> primaryKeys = tapTable.primaryKeys(true);
//        DorisTableType uniqueType = Boolean.TRUE.equals(dorisConfig.getUpdateSpecific()) && DorisTableType.Aggregate.toString().equals(dorisConfig.getUniqueKeyType()) ? DorisTableType.Aggregate : DorisTableType.Unique;
//        long bucket = (EmptyKit.isNotNull(tapTable.getTableAttr()) && EmptyKit.isNotNull((tapTable.getTableAttr().get("capacity")))) ?
//                (Math.min(Long.parseLong(tapTable.getTableAttr().get("capacity").toString()) / 1000000L, 14) + 2) : 16;
//        if (CollectionUtils.isEmpty(primaryKeys)) {
//            //append mode
//            if (EmptyKit.isEmpty(dorisConfig.getDuplicateKey())) {
//                Collection<String> allColumns = tapTable.getNameFieldMap().keySet();
//                sql = "CREATE TABLE IF NOT EXISTS " + getSchemaAndTable(tapTable.getId()) +
//                        "(" + commonSqlMaker.buildColumnDefinition(tapTable, true) + ") " +
//                        uniqueType + " KEY (`" + String.join("`,`", allColumns) + "`) " +
//                        "DISTRIBUTED BY HASH(`" + String.join("`,`", allColumns) + "`) BUCKETS " + bucket + " " +
//                        "PROPERTIES(\"replication_num\" = \"" +
//                        dorisConfig.getReplicationNum().toString() +
//                        "\"" + (uniqueType == DorisTableType.Unique ? ", \"enable_unique_key_merge_on_write\" = \"true\", \"store_row_column\" = \"true\"" : "") + ")";
//            } else {
//                sql = "CREATE TABLE IF NOT EXISTS " + getSchemaAndTable(tapTable.getId()) +
//                        "(" + ((DorisSqlMaker) commonSqlMaker).buildColumnDefinitionByOrder(tapTable, dorisConfig.getDuplicateKey(), false) + ") " +
//                        "DUPLICATE KEY (`" + String.join("`,`", dorisConfig.getDuplicateKey()) + "`) " +
//                        "DISTRIBUTED BY HASH(`" + String.join("`,`", dorisConfig.getDistributedKey()) + "`) BUCKETS " + bucket + " " +
//                        "PROPERTIES(\"replication_num\" = \"" +
//                        dorisConfig.getReplicationNum().toString() +
//                        "\")";
//            }
//        } else {
//            sql = "CREATE TABLE IF NOT EXISTS " + getSchemaAndTable(tapTable.getId()) +
//                    "(" + ((DorisSqlMaker) commonSqlMaker).buildColumnDefinitionByOrder(tapTable, primaryKeys, uniqueType == DorisTableType.Aggregate) + ") " +
//                    uniqueType + " KEY (`" + String.join("`,`", primaryKeys) + "`) " +
//                    "DISTRIBUTED BY HASH(`" + String.join("`,`", primaryKeys) + "`) BUCKETS " + bucket + " " +
//                    "PROPERTIES(\"replication_num\" = \"" +
//                    dorisConfig.getReplicationNum().toString() +
//                    "\"" + (uniqueType == DorisTableType.Unique ? ", \"enable_unique_key_merge_on_write\" = \"true\", \"store_row_column\" = \"true\"" : "") + ")";
//        }
//        createTableOptions.setTableExists(false);
//        try {
//            dorisJdbcContext.execute(sql);
//            return createTableOptions;
//        } catch (Exception e) {
//            exceptionCollector.collectWritePrivileges("createTable", Collections.emptyList(), e);
//            throw new RuntimeException("Create Table " + tapTable.getId() + " Failed | Error: " + e.getMessage() + " | Sql: " + sql, e);
//        }
//    }

    //the second method to load schema instead of mysql
    @Override
    protected void singleThreadDiscoverSchema(List<DataMap> subList, Consumer<List<TapTable>> consumer) throws SQLException {
        Map<String, String> comments = new LinkedHashMap<>();
        subList.forEach(row -> comments.put(row.getString("tableName"), row.getString("tableComment")));
        List<TapTable> tapTableList = dorisJdbcContext.queryTablesDesc(new ArrayList<>(comments.keySet()));
        tapTableList.forEach(table -> table.setComment(comments.get(table.getId())));
        syncSchemaSubmit(tapTableList, consumer);
    }

    protected TapField makeTapField(DataMap dataMap) {
        return new MysqlColumn(dataMap).getTapField();
    }

    @Override
    public void onStop(TapConnectionContext connectionContext) {
        synchronized (dorisStreamLoaderMap) {
            stopped = true;
            for (DorisStreamLoader loader : dorisStreamLoaderMap.values()) {
                try {
                    loader.drain();
                } catch (Exception failure) {
                    tapLogger.warn("Doris final flush failed, leaving the checkpoint unconfirmed", failure);
                }
            }
            coordinator.stop();
            dorisStreamLoaderMap.values().forEach(DorisStreamLoader::shutdown);
            dorisStreamLoaderMap.clear();
        }
        EmptyKit.closeQuietly(dorisJdbcContext);
    }

    private TableInfo getTableInfo(TapConnectionContext tapConnectorContext, String tableName) {
        DataMap dataMap = dorisJdbcContext.getTableInfo(tableName);
        TableInfo tableInfo = TableInfo.create();
        tableInfo.setNumOfRows(Long.valueOf(dataMap.getString("TABLE_ROWS")));
        tableInfo.setStorageSize(Long.valueOf(dataMap.getString("DATA_LENGTH")));
        return tableInfo;
    }

    protected void fieldDDLHandler(TapConnectorContext tapConnectorContext, TapFieldBaseEvent tapFieldBaseEvent) throws SQLException {
        drainPending();
        List<String> sqlList = fieldDDLHandlers.handle(tapFieldBaseEvent, tapConnectorContext);
        if (null == sqlList) {
            return;
        }
        try {
            tapLogger.info("Field ddl handler: {}", sqlList);
            jdbcContext.batchExecute(sqlList);
        } catch (SQLException e) {
            if (e.getErrorCode() == 1105 && e.getMessage().contains("Nothing is changed")) {
                return;
            }
            exceptionCollector.collectWritePrivileges("execute sqls: " + TapSimplify.toJson(sqlList), Collections.emptyList(), e);
            throw e;
        }
    }

    @Override
    protected void processDataMap(DataMap dataMap, TapTable tapTable) {
        if (!dorisConfig.getOldVersionTimezone()) {
            for (Map.Entry<String, Object> entry : dataMap.entrySet()) {
                Object value = entry.getValue();
                if (value instanceof LocalDateTime) {
                    if (!tapTable.getNameFieldMap().containsKey(entry.getKey())) {
                        continue;
                    }
                    entry.setValue(((LocalDateTime) value).minusHours(dorisConfig.getZoneOffsetHour()));
                } else if (value instanceof java.sql.Date) {
                    entry.setValue(Instant.ofEpochMilli(((Date) value).getTime()).atZone(ZoneId.systemDefault()).toLocalDateTime());
                } else if (value instanceof String && tapTable.getNameFieldMap().get(entry.getKey()).getDataType().equals("largeint")) {
                    entry.setValue(new BigDecimal((String) value));
                }
            }
        }
    }

    @Override
    protected Object filterData(Object obj, String columnType) {
        if (obj == null) {
            return null;
        }
        if (dorisConfig.getOldVersionTimezone()) {
            return obj;
        }
        switch (columnType) {
            case "DATETIME":
                return ((LocalDateTime) obj).minusHours(dorisConfig.getZoneOffsetHour());
            case "DATE":
                return Instant.ofEpochMilli(((Date) obj).getTime()).atZone(ZoneId.systemDefault()).toLocalDateTime();
            default:
                return obj;
        }
    }
}
