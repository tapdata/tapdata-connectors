package io.tapdata.oceanbase.cdc;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NegotiationType;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.netty.util.BooleanSupplier;
import io.tapdata.common.concurrent.ConcurrentProcessor;
import io.tapdata.common.concurrent.TapExecutors;
import io.tapdata.common.ddl.DDLFactory;
import io.tapdata.common.ddl.ccj.CCJBaseDDLWrapper;
import io.tapdata.common.ddl.type.DDLParserType;
import io.tapdata.common.ddl.wrapper.DDLWrapperConfig;
import io.tapdata.connector.mysql.ddl.ccj.MysqlDDLWrapper;
import io.tapdata.data.ob.*;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.TapDDLUnknownEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.kit.EmptyKit;
import io.tapdata.kit.StringKit;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.util.DateUtil;

import java.io.UnsupportedEncodingException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;



import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static io.tapdata.base.ConnectorBase.list;

public class OceanbaseReaderV2 {

    protected OceanbaseConfig oceanbaseConfig;
    protected List<String> tableList;
    protected KVReadOnlyMap<TapTable> tableMap;
    protected StreamReadConsumer consumer;
    protected Object offsetState;
    protected int recordSize;
    private final Map<String, String> fullTypes = new ConcurrentHashMap<>();
    private final Map<String, String> dataTypeMap = new ConcurrentHashMap<>();
    private final Map<String, String> dataFormatMap = new ConcurrentHashMap<>();
    protected final String connectorId;
    private ManagedChannel readChannel;
    private volatile boolean stopped;
    private ObReadLogServerGrpc.ObReadLogServerBlockingStub blockingStub;
    protected final AtomicBoolean ddlStop = new AtomicBoolean(false);
    private DDLParserType ddlParserType = DDLParserType.MYSQL_CCJ_SQL_PARSER;
    private static final DDLWrapperConfig DDL_WRAPPER_CONFIG = CCJBaseDDLWrapper.CCJDDLWrapperConfig.create().split("`");


    public OceanbaseReaderV2(OceanbaseConfig oceanbaseConfig, String connectorId) {
        this.oceanbaseConfig = oceanbaseConfig;
        this.connectorId = connectorId;
    }

    public void init(List<String> tableList, KVReadOnlyMap<TapTable> tableMap, Object offsetState, int recordSize, StreamReadConsumer consumer) {
        this.tableList = tableList;
        this.offsetState = offsetState;
        this.recordSize = recordSize;
        this.consumer = consumer;
        this.tableMap = tableMap;
        generateDataTypeMap(tableMap);
        initSource();
    }

    protected void initSource() {
        readChannel = NettyChannelBuilder.forAddress(oceanbaseConfig.getRawLogServerHost(), oceanbaseConfig.getRawLogServerPort())
                .maxInboundMessageSize(Integer.MAX_VALUE)
                .negotiationType(NegotiationType.PLAINTEXT).build();
        blockingStub = ObReadLogServerGrpc.newBlockingStub(readChannel);
    }

    protected void generateDataTypeMap(KVReadOnlyMap<TapTable> tableMap) {
        for (String table : tableList) {
            TapTable tapTable = tableMap.get(table);
            if (tapTable == null) {
                tapTable = tableMap.get(table.toLowerCase(Locale.ROOT));
            }
            if (tapTable == null) {
                tapTable = tableMap.get(table.toUpperCase(Locale.ROOT));
            }
            if (tapTable != null) {
                for (Map.Entry<String, TapField> entry : tapTable.getNameFieldMap().entrySet()) {
                    cacheDataType(table, entry.getKey(), entry.getValue().getDataType());
                }
            }
        }
    }

    private void cacheDataType(String table, String field, String type) {
        String column = table + "." + field;
        fullTypes.put(column.toLowerCase(Locale.ROOT), type);
        String normalized = StringKit.removeParentheses(type).toLowerCase(Locale.ROOT)
                .replace(" unsigned", "").replace(" zerofill", "");
        dataTypeMap.put(column, normalized);
        dataTypeMap.put(column.toLowerCase(Locale.ROOT), normalized);
        dataFormatMap.remove(column);
        dataFormatMap.remove(column.toLowerCase(Locale.ROOT));
    }

    private void removeCachedColumn(String table, String field) {
        String column = table + "." + field;
        fullTypes.remove(column.toLowerCase(Locale.ROOT));
        dataTypeMap.remove(column);
        dataTypeMap.remove(column.toLowerCase(Locale.ROOT));
        dataFormatMap.remove(column);
        dataFormatMap.remove(column.toLowerCase(Locale.ROOT));
    }

    void applyDdlToCachedSchema(TapDDLEvent event) {
        String table = event.getTableId();
        if (event instanceof TapNewFieldEvent) {
            for (TapField field : ((TapNewFieldEvent) event).getNewFields()) {
                cacheDataType(table, field.getName(), field.getDataType());
            }
        } else if (event instanceof TapDropFieldEvent) {
            removeCachedColumn(table, ((TapDropFieldEvent) event).getFieldName());
        } else if (event instanceof TapAlterFieldNameEvent) {
            io.tapdata.entity.event.ddl.entity.ValueChange<String> change =
                    ((TapAlterFieldNameEvent) event).getNameChange();
            if (change != null) {
                String type = fullTypes.get((table + "." + change.getBefore()).toLowerCase(Locale.ROOT));
                if (type != null) {
                    removeCachedColumn(table, change.getBefore());
                    cacheDataType(table, change.getAfter(), type);
                }
            }
        } else if (event instanceof TapAlterFieldAttributesEvent) {
            TapAlterFieldAttributesEvent attributes = (TapAlterFieldAttributesEvent) event;
            if (attributes.getDataTypeChange() != null && attributes.getDataTypeChange().getAfter() != null) {
                cacheDataType(table, attributes.getFieldName(), attributes.getDataTypeChange().getAfter());
            }
        }
    }

    public void start(BooleanSupplier isAlive) throws Throwable {
        if (stopped || !isAlive.get()) {
            return;
        }
        Iterator<ReadLogResponse> iterator = blockingStub.startReadLog(ReadLogRequest.newBuilder().setSource(
                ReaderSource.newBuilder()
                        .setRootserverList(oceanbaseConfig.getRootServerList())
                        .setClusterUser(oceanbaseConfig.getCdcUser())
                        .setClusterPassword(oceanbaseConfig.getCdcPassword())
                        .setTbWhiteList(tableList.stream().map(table -> oceanbaseConfig.getTenant() + "." + oceanbaseConfig.getDatabase() + "." + table).collect(Collectors.joining("|")))
                        .build()).setStime((Long) offsetState).setTaskId(connectorId).build());
        run(new Iterator<ReadLogPayload>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public ReadLogPayload next() {
                return iterator.next().getPayload();
            }
        }, isAlive);
    }

    protected void run(Iterator<ReadLogPayload> payloads, BooleanSupplier isAlive) throws Throwable {
        consumer.streamReadStarted();
        AtomicReference<Throwable> throwable = new AtomicReference<>();
        try (
                ConcurrentProcessor<ReadLogPayload, MessageEvent> concurrentProcessor = TapExecutors.createSimple(8, 32, "OceanBaseReader-Processor")
        ) {
            Thread t = new Thread(() -> {
                AtomicReference<List<TapEvent>> events = new AtomicReference<>(list());
                int heartbeat = 0;
                long lastTimestamp = 0L;
                try {
                    while (isAlive.get()) {
                        MessageEvent messageEvent = concurrentProcessor.get(100, TimeUnit.MILLISECONDS);
                        if (EmptyKit.isNotNull(messageEvent)) {
                            if (messageEvent.getPayload().getOpValue() == 7) {
                                if (heartbeat++ > 3) {
                                    consumer.accept(Collections.singletonList(new HeartbeatEvent().init().referenceTime(messageEvent.getPayload().getTransactionTime() * 1000)), messageEvent.getPayload().getTransactionTime());
                                    heartbeat = 0;
                                }
                                continue;
                            } else if (messageEvent.getPayload().getOpValue() == 6) {
                                events.get().addAll(messageEvent.getEvent());
                                consumer.accept(events.get(), messageEvent.getPayload().getTransactionTime());
                                events.set(new ArrayList<>());
                                // The engine's tableMap may still contain the startup schema. Advance
                                // decoding from the ordered DDL before releasing subsequent DML workers.
                                for (TapEvent event : messageEvent.getEvent()) {
                                    if (event instanceof TapDDLEvent) applyDdlToCachedSchema((TapDDLEvent) event);
                                }
                                ddlStop.set(false);
                                continue;
                            }
                            events.get().addAll(messageEvent.getEvent());
                            lastTimestamp = messageEvent.getPayload().getTransactionTime();
                            if (events.get().size() >= recordSize) {
                                consumer.accept(events.get(), lastTimestamp);
                                events.set(new ArrayList<>());
                            }
                        } else {
                            if (events.get().size() > 0) {
                                consumer.accept(events.get(), lastTimestamp);
                                events.set(new ArrayList<>());
                            }
                        }
                    }
                } catch (Exception e) {
                    throwable.set(e);
                }
            });
            t.setName("OceanBaseReader-Consumer");
            t.start();
            while (isAlive.get() && payloads.hasNext()) {
                if (EmptyKit.isNotNull(throwable.get())) {
                    throw throwable.get();
                }
                ReadLogPayload payload = payloads.next();
                while (ddlStop.get() && isAlive.get()) {
                    if (throwable.get() != null) throw throwable.get();
                    TapSimplify.sleep(50);
                }
                if (payload.getOpValue() == 6) {
                    ddlStop.set(true);
                }
                try {
                    concurrentProcessor.runAsync(payload, e -> {
                        try {
                            return emit(e);
                        } catch (Exception er) {
                            throwable.set(er);
                            return null;
                        }
                    });
                } catch (Exception e) {
                    throwable.set(e);
                }
            }
        }
        consumer.streamReadEnded();
        if (EmptyKit.isNotNull(throwable.get())) {
            throw throwable.get();
        }
        if (isAlive.get()) {
            throw new RuntimeException("Exception occurs in OceanBase Log Miner service");
        }
    }

    // JSqlParser 4.4 rejects DROP DEFAULT and reads SET as a column type.
    private static final String IDENTIFIER = "(`[^`]+`|[\\p{L}\\p{N}_$]+)";
    private static final Pattern ALTER_DEFAULT = Pattern.compile(
            "(?i)ALTER\\s+TABLE\\s+(?:" + IDENTIFIER + "\\s*\\.\\s*)?" + IDENTIFIER
                    + "\\s+ALTER\\s+(?:COLUMN\\s+)?" + IDENTIFIER
                    + "\\s+(?:DROP\\s+DEFAULT|SET\\s+DEFAULT\\s+(.+?))\\s*;?");
    private static final Pattern LITERAL = Pattern.compile("[+-]?[0-9]+(?:\\.[0-9]+)?|'(?:[^'\\\\]++|'')*+'");

    static String ddlForParsing(String sql) {
        return SqlCommentUtils.removeComments(sql).trim();
    }

    private boolean emitDefaultChange(String sql, ReadLogPayload payload, List<TapEvent> events) {
        Matcher match = ALTER_DEFAULT.matcher(sql);
        if (!match.matches()) return false;
        String table = match.group(2).replace("`", "");
        if (tableList != null && !tableList.contains(table)) return true;
        String field = match.group(3).replace("`", "");
        String type = fullTypes.get((table + "." + field).toLowerCase(Locale.ROOT));
        String value = match.group(4);
        if (type == null || (value != null && !LITERAL.matcher(value).matches())) {
            throw new IllegalArgumentException("Missing column type or unsupported default expression");
        }
        if (value != null && value.startsWith("'")) {
            value = value.substring(1, value.length() - 1).replace("''", "'");
        }
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent();
        event.setTableId(table);
        event.fieldName(field);
        event.dataType(ValueChange.create(type));
        event.defaultChange(ValueChange.create(value));
        event.setTime(System.currentTimeMillis());
        event.setReferenceTime(payload.getTransactionTime() * 1000);
        event.setOriginDDL(payload.getDdl());
        events.add(event);
        return true;
    }

    private MessageEvent emit(ReadLogPayload payload) throws UnsupportedEncodingException {
        String tableName = payload.getTbname();
        AtomicLong lastTransactionTime = new AtomicLong(payload.getTransactionTime());
        List<TapEvent> tapEvents = new ArrayList<>();
        switch (payload.getOpValue()) {
            case 3:
                tapEvents.add(new TapInsertRecordEvent().init().table(tableName)
                        .after(getRecord(payload, false)).referenceTime(lastTransactionTime.get() * 1000));
                break;
            case 4:
                tapEvents.add(new TapUpdateRecordEvent().init().table(tableName)
                        .after(getRecord(payload, false)).before(getRecord(payload, true))
                        .referenceTime(lastTransactionTime.get() * 1000));
                break;
            case 5:
                tapEvents.add(new TapDeleteRecordEvent().init().table(tableName)
                        .before(getRecord(payload, true)).referenceTime(lastTransactionTime.get() * 1000));
                break;
            case 6:
                try {
                    String sql = ddlForParsing(payload.getDdl());
                    if (emitDefaultChange(sql, payload, tapEvents)) break;
                    DDLFactory.ddlToTapDDLEvent(ddlParserType, sql,
                            DDL_WRAPPER_CONFIG,
                            tableMap,
                            tapDDLEvent -> {
                                tapDDLEvent.setTime(System.currentTimeMillis());
                                tapDDLEvent.setReferenceTime(lastTransactionTime.get() * 1000);
                                tapDDLEvent.setOriginDDL(payload.getDdl());
                                tapEvents.add(tapDDLEvent);
                            }, (ddl, wrapper) -> {
                                boolean unIgnoreTable = true;
                                if (wrapper instanceof MysqlDDLWrapper) {
                                    String table = ((MysqlDDLWrapper) wrapper).getTableName(ddl);
                                    unIgnoreTable = null == tableList || tableList.contains(table);
                                }
                                return unIgnoreTable;
                            });
                } catch (Throwable e) {
                    TapDDLEvent tapDDLEvent = new TapDDLUnknownEvent();
                    tapDDLEvent.setTime(System.currentTimeMillis());
                    tapDDLEvent.setReferenceTime(lastTransactionTime.get() * 1000);
                    tapDDLEvent.setOriginDDL(payload.getDdl());
                    tapEvents.add(tapDDLEvent);
                }
                break;
            case 7:
                tapEvents.add(new HeartbeatEvent().init().referenceTime(lastTransactionTime.get() * 1000));
                break;
            default:
                throw new RuntimeException("Unknown operation type: " + payload.getOpValue());
        }
        return new MessageEvent(tapEvents, payload);
    }

    public synchronized void stop() {
        if (stopped || blockingStub == null) {
            return;
        }
        stopped = true;
        try {
            blockingStub.withDeadlineAfter(5, TimeUnit.SECONDS)
                    .stopReadLog(StopReadLogRequest.newBuilder().setTaskId(connectorId).build());
        } finally {
            readChannel.shutdownNow();
        }
    }

    private Map<String, Object> getRecord(ReadLogPayload payload, boolean isBefore) throws UnsupportedEncodingException {
        Map<String, Object> record = new HashMap<>();
        if (isBefore) {
            for (int i = 0; i < payload.getBeforeCount(); i++) {
                String columnName = payload.getBefore(i).getColumnName();
                putColumnValue(record, payload.getTbname(), columnName, payload.getBefore(i));
            }
        } else {
            for (int i = 0; i < payload.getAfterCount(); i++) {
                String columnName = payload.getAfter(i).getColumnName();
                putColumnValue(record, payload.getTbname(), columnName, payload.getAfter(i));
            }
        }
        return record;
    }

    private void putColumnValue(Map<String, Object> record, String tableName, String columnName, Value value) throws UnsupportedEncodingException {
        String qualifiedColumn = tableName + "." + columnName;
        if (isInternalColumnWithoutMetadata(qualifiedColumn, columnName)) {
            return;
        }
        record.put(columnName, parseValueString(qualifiedColumn, value));
    }

    private boolean isInternalColumnWithoutMetadata(String qualifiedColumn, String columnName) {
        return columnName.startsWith("__")
                && !dataTypeMap.containsKey(qualifiedColumn)
                && !dataTypeMap.containsKey(qualifiedColumn.toLowerCase(Locale.ROOT));
    }

    private Object parseValueString(String column, Value value) throws UnsupportedEncodingException {
        String dataType = dataTypeMap.get(column);
        if (dataType == null) {
            dataType = dataTypeMap.get(column.toLowerCase(Locale.ROOT));
        }
        if (dataType == null) {
            throw new IllegalStateException("Missing OceanBase data type metadata for " + column);
        }
        if (value.getIsNull()) {
            return null;
        }
        // The native helper chooses the oneof field by ASCII content, independently of SQL type.
        if ("binary".equals(dataType) || "varbinary".equals(dataType)) {
            return (value.hasValueBytes() ? value.getValueBytes() : value.getValueStringBytes()).toByteArray();
        }
        String valueString = value.hasValueBytes() ? value.getValueBytes().toStringUtf8() : value.getValueString();
        switch (dataType) {
            case "tinyint":
            case "smallint":
            case "mediumint":
            case "int":
            case "bigint":
            case "decimal":
            case "double":
            case "float":
                return new BigDecimal(valueString);
            case "datetime": {
                String dataFormat = dataFormatMap.get(column);
                if (EmptyKit.isNull(dataFormat)) {
                    dataFormat = DateUtil.determineDateFormat(valueString);
                    dataFormatMap.put(column, dataFormat);
                }
                Object parsed = DateUtil.parseInstantWithZone(valueString, dataFormat, oceanbaseConfig.getZoneId());
                return parsed instanceof ZonedDateTime
                        ? ((ZonedDateTime) parsed).withZoneSameInstant(ZoneOffset.UTC).toLocalDateTime() : parsed;
            }
            case "date": {
                return LocalDate.parse(valueString).atStartOfDay();
            }
            case "timestamp": {
                String dataFormat = dataFormatMap.get(column);
                if (EmptyKit.isNull(dataFormat)) {
                    dataFormat = DateUtil.determineDateFormat(valueString);
                    dataFormatMap.put(column, dataFormat);
                }
                return DateUtil.parseInstantWithHour(valueString, dataFormat, oceanbaseConfig.getZoneOffsetHour());
            }
            case "year":
                return Integer.parseInt(valueString);
            case "bit":
                if (valueString.length() > 1) {
                    return valueString.getBytes();
                } else {
                    return "1".equals(valueString);
                }
            case "tinytext":
            case "text":
            case "mediumtext":
            case "longtext":
                return new String(Base64.getDecoder().decode(valueString), StandardCharsets.UTF_8);
            case "tinyblob":
            case "blob":
            case "mediumblob":
            case "longblob":
                return Base64.getDecoder().decode(valueString);
            default:
                return valueString;
        }
    }

    static class MessageEvent {
        private final ReadLogPayload payload;
        private final List<TapEvent> event;

        public MessageEvent(List<TapEvent> event, ReadLogPayload payload) {
            this.payload = payload;
            this.event = event;
        }

        public ReadLogPayload getPayload() {
            return payload;
        }

        public List<TapEvent> getEvent() {
            return event;
        }
    }

}
