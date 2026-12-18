package io.tapdata.connector.doris;

import io.tapdata.common.CommonDbConnector;
import io.tapdata.common.ResultSetConsumer;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.ddl.DorisDDLSqlGenerator;
import io.tapdata.connector.doris.streamload.DorisStreamLoader;
import io.tapdata.connector.doris.streamload.DorisTableType;
import io.tapdata.connector.doris.streamload.HttpUtil;
import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.mysql.bean.MysqlColumn;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.ddl.table.*;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.*;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.simplify.pretty.BiClassHandlers;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.kit.EmptyKit;
import io.tapdata.kit.ErrorKit;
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
import org.apache.http.impl.client.CloseableHttpClient;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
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
    private final Map<String, DorisStreamLoader> dorisStreamLoaderMap = new ConcurrentHashMap<>();


    @Override
    protected void queryAdvanceFilterRows(String sql, ResultSetConsumer consumer) throws SQLException {
        // Connector/J uses this fetch size for client-side streaming.
        jdbcContext.query(sql, Integer.MIN_VALUE, consumer);
    }

    @Override
    public void onStart(TapConnectionContext tapConnectionContext) {
        this.dorisConfig = new DorisConfig().load(tapConnectionContext.getConnectionConfig());
        isConnectorStarted(tapConnectionContext, connectorContext -> {
            dorisConfig.load(connectorContext.getNodeConfig());
            dorisConfig.setTableConfig(tapConnectionContext.getTableNodeConfig());
        });
        dorisJdbcContext = new DorisJdbcContext(dorisConfig);

        if (tapConnectionContext instanceof TapConnectorContext) {
            ddlSqlGenerator = new DorisDDLSqlGenerator();
        }
        tapLogger = tapConnectionContext.getLog();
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
        connectorFunctions.supportCreateTableV2(this::createDorisTable);
        connectorFunctions.supportClearTable(this::clearTable);
        connectorFunctions.supportDropTable(this::dropTable);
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

    @Override
    protected RetryOptions errorHandle(TapConnectionContext tapConnectionContext, PDKMethod pdkMethod, Throwable throwable) {
        RetryOptions retryOptions = RetryOptions.create();
        if (null != matchThrowable(throwable, DorisRetryableException.class)
                || null != matchThrowable(throwable, IOException.class)) {
            retryOptions.needRetry(true);
            return retryOptions;
        }
        return retryOptions;
    }

    public DorisStreamLoader getDorisStreamLoader() {
        String threadName = Thread.currentThread().getName();
        if (!dorisStreamLoaderMap.containsKey(threadName)) {
            DorisJdbcContext context = new DorisJdbcContext(dorisConfig);
            CloseableHttpClient httpClient;
            if (Boolean.TRUE.equals(dorisConfig.getUseHTTPS())) {
                httpClient = HttpUtil.generationHttpClient();
            } else {
                httpClient = new HttpUtil().getHttpClient();
            }
            DorisStreamLoader dorisStreamLoader = new DorisStreamLoader(context, httpClient);
            dorisStreamLoaderMap.put(threadName, dorisStreamLoader);
        }
        return dorisStreamLoaderMap.get(threadName);
    }

    private void writeRecord(TapConnectorContext connectorContext, List<TapRecordEvent> tapRecordEvents, TapTable tapTable, Consumer<WriteListResult<TapRecordEvent>> writeListResultConsumer) throws Throwable {
        try {
                getDorisStreamLoader().writeRecord(tapRecordEvents, tapTable, writeListResultConsumer);
        } catch (Throwable t) {
            dorisStreamLoaderMap.computeIfPresent(Thread.currentThread().getName(), (key, value) -> {
                value.shutdown();
                return null;
            });
            exceptionCollector.collectWritePrivileges("writeRecord", Collections.emptyList(), t);
            throw t;
        }
    }

    protected CreateTableOptions createDorisTable(TapConnectorContext connectorContext, TapCreateTableEvent createTableEvent) throws SQLException {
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
            dorisJdbcContext.execute(createTableSql);
            return createTableOptions;
        } catch (Exception e) {
            exceptionCollector.collectWritePrivileges("createTable", Collections.emptyList(), e);
            throw new RuntimeException("Create Table " + tapTable.getId() + " Failed | Error: " + e.getMessage() + " | Sql: " + createTableSql, e);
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
        stringBuilder.append("`) DISTRIBUTED BY HASH(`");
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

    @Override
    protected void singleThreadDiscoverSchema(List<DataMap> subList, Consumer<List<TapTable>> consumer) throws SQLException {
        List<TapTable> tapTableList = dorisJdbcContext.queryTablesDesc(subList.stream().map(v -> v.getString("tableName")).collect(Collectors.toList()));
        syncSchemaSubmit(tapTableList, consumer);
    }

    @Override
    protected TapField makeTapField(DataMap dataMap) {
        return new MysqlColumn(dataMap).getTapField();
    }

    @Override
    public void onStop(TapConnectionContext connectionContext) {
        ErrorKit.ignoreAnyError(() -> {
            for (DorisStreamLoader dorisStreamLoader : dorisStreamLoaderMap.values()) {
                if (EmptyKit.isNotNull(dorisStreamLoader)) {
                    dorisStreamLoader.shutdown();
                }
            }
        });
        EmptyKit.closeQuietly(dorisJdbcContext);
    }

    private TableInfo getTableInfo(TapConnectionContext tapConnectorContext, String tableName) {
        DataMap dataMap = dorisJdbcContext.getTableInfo(tableName);
        TableInfo tableInfo = TableInfo.create();
        tableInfo.setNumOfRows(Long.valueOf(dataMap.getString("TABLE_ROWS")));
        tableInfo.setStorageSize(Long.valueOf(dataMap.getString("DATA_LENGTH")));
        return tableInfo;
    }

    @Override
    protected void fieldDDLHandler(TapConnectorContext tapConnectorContext, TapFieldBaseEvent tapFieldBaseEvent) throws SQLException {
        List<String> sqlList = fieldDDLHandlers.handle(tapFieldBaseEvent, tapConnectorContext);
        if (null == sqlList) {
            return;
        }
        try {
            tapLogger.info("Field ddl handler: {}", sqlList);
            jdbcContext.batchExecute(sqlList);
        } catch (SQLException e) {
            if (tapFieldBaseEvent instanceof TapNewFieldEvent && isDuplicateColumn(e)) {
                try {
                    if (addedColumnsMatch((TapNewFieldEvent) tapFieldBaseEvent, commonDbConfig.getDatabase(), jdbcContext)) {
                        tapLogger.warn("Doris ADD COLUMN already applied, verified target columns for table {}",
                                tapFieldBaseEvent.getTableId());
                        return;
                    }
                } catch (SQLException verificationFailure) {
                    e.addSuppressed(verificationFailure);
                }
            }
            if (e.getErrorCode() == 1105 && String.valueOf(e.getMessage()).contains("Nothing is changed")) {
                return;
            }
            exceptionCollector.collectWritePrivileges("execute sqls: " + TapSimplify.toJson(sqlList), Collections.emptyList(), e);
            throw e;
        }
    }

    static boolean isDuplicateColumn(SQLException error) {
        return error.getErrorCode() == 1060 || String.valueOf(error.getMessage())
                .contains("Can not add column which already exists in base table:");
    }

    static boolean addedColumnsMatch(TapNewFieldEvent event, String database, io.tapdata.common.JdbcContext jdbcContext) throws SQLException {
        String sql = "DESC `" + database.replace("`", "``") + "`.`"
                + event.getTableId().replace("`", "``") + "`";
        Map<String, TapField> pending = new LinkedHashMap<>();
        for (TapField field : event.getNewFields()) {
            if (pending.put(DorisDDLSqlGenerator.addedColumnName(field.getName()), field) != null) {
                return false;
            }
        }
        if (pending.isEmpty()) {
            return false;
        }
        jdbcContext.query(sql, rows -> {
            while (rows.next()) {
                String name = rows.getString("Field");
                TapField field = pending.get(name);
                if (field != null && matchesColumn(field, rows)) {
                    pending.remove(name);
                }
            }
        });
        return pending.isEmpty();
    }

    private static boolean matchesColumn(TapField field, java.sql.ResultSet rows) throws SQLException {
        String defaultValue = rows.getString("Default");
        return field.getDataType().equalsIgnoreCase(rows.getString("Type"))
                && field.getNullable() != null
                && (field.getNullable() ? "YES" : "NO").equalsIgnoreCase(rows.getString("Null"))
                && (Boolean.TRUE.equals(field.getPrimaryKey()) ? "true" : "false").equalsIgnoreCase(rows.getString("Key"))
                && (field.getDefaultValue() == null ? defaultValue == null
                        : field.getDefaultValue().toString().equals(defaultValue));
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
