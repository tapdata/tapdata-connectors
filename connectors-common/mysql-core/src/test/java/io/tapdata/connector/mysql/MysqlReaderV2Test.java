package io.tapdata.connector.mysql;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.*;
import io.tapdata.connector.mysql.config.MysqlConfig;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.TimeZone;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.ArrayList;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MysqlReaderV2Test {

    private MysqlReaderV2 mysqlReader;
    private KVReadOnlyMap<TapTable> tableMap;

    @BeforeEach
    void setUp() throws Throwable {
        MysqlJdbcContextV2 jdbcContext = mock(MysqlJdbcContextV2.class);
        MysqlConfig mysqlConfig = mock(MysqlConfig.class);
        when(jdbcContext.getConfig()).thenReturn(mysqlConfig);
        mysqlReader = new MysqlReaderV2(jdbcContext, mock(Log.class), TimeZone.getDefault());
        tableMap = mock(KVReadOnlyMap.class);
        mysqlReader.init(null, tableMap, null, 1, null);
    }

    @Test
    void shouldSkipMetadataRefreshWhenTableIsUnavailable() {
        when(tableMap.get("missing_table")).thenReturn(null);

        assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(mysqlReader, "ddlFlush", "missing_table"));
    }

    @Test
    void shouldSkipMetadataRefreshWhenFieldsAreUnavailable() {
        TapTable tapTable = mock(TapTable.class);
        when(tableMap.get("empty_table")).thenReturn(tapTable);
        when(tapTable.getNameFieldMap()).thenReturn(null);

        assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(mysqlReader, "ddlFlush", "empty_table"));
    }

    @Test
    void shouldInsertAddedFieldAtItsPhysicalColumnPosition() {
        @SuppressWarnings("unchecked")
        Map<String, LinkedHashMap<String, String>> types = (Map<String, LinkedHashMap<String, String>>) ReflectionTestUtils.getField(mysqlReader, "dataTypeMap");
        LinkedHashMap<String, String> initial = new LinkedHashMap<>();
        initial.put("id", "int");
        initial.put("before_col", "varchar");
        initial.put("after_col", "varchar");
        types.put("orders", initial);

        TapNewFieldEvent ddl = new TapNewFieldEvent();
        ddl.setTableId("orders");
        ddl.setOriginDDL("ALTER TABLE orders ADD COLUMN inserted_col varchar AFTER id");
        ddl.field(new TapField("inserted_col", "varchar").pos(2));
        ReflectionTestUtils.invokeMethod(mysqlReader, "applyDdlToCachedSchema", ddl, "test_db");

        org.junit.jupiter.api.Assertions.assertEquals(
                java.util.List.of("id", "inserted_col", "before_col", "after_col"),
                new java.util.ArrayList<>(types.get("orders").keySet()));
    }

    @Test
    void shouldUpdateSchemaQualifiedCacheForDdlWithUnqualifiedTableId() {
        ReflectionTestUtils.setField(mysqlReader, "withSchema", true);
        @SuppressWarnings("unchecked")
        Map<String, LinkedHashMap<String, String>> types = (Map<String, LinkedHashMap<String, String>>) ReflectionTestUtils.getField(mysqlReader, "dataTypeMap");
        LinkedHashMap<String, String> initial = new LinkedHashMap<>();
        initial.put("id", "int");
        initial.put("tail_col", "varchar");
        types.put("test_db.orders", initial);

        TapNewFieldEvent ddl = new TapNewFieldEvent();
        ddl.setTableId("orders");
        ddl.setOriginDDL("ALTER TABLE orders ADD COLUMN first_col varchar FIRST");
        ddl.field(new TapField("first_col", "varchar").pos(1));
        ReflectionTestUtils.invokeMethod(mysqlReader, "applyDdlToCachedSchema", ddl, "test_db");

        org.junit.jupiter.api.Assertions.assertEquals(
                java.util.List.of("first_col", "id", "tail_col"),
                new java.util.ArrayList<>(types.get("test_db.orders").keySet()));
        org.junit.jupiter.api.Assertions.assertEquals(1, types.size());
        org.junit.jupiter.api.Assertions.assertNull(types.get("orders"));
    }

    static Stream<Arguments> quotedColumnPositions() {
        return Stream.of(
                Arguments.of("`my col`", "my col", "id", "id", false),
                Arguments.of("`my-col`", "my-col", "`old col`", "old col", false),
                Arguments.of("`my``col`", "my`col", "`old``col`", "old`col", false),
                Arguments.of("\"my col\"", "my col", "\"old col\"", "old col", false),
                Arguments.of("\"my\"\"col\"", "my\"col", "\"old\"\"col\"", "old\"col", false),
                Arguments.of("`my col`", "my col", "id", "id", true));
    }

    @ParameterizedTest
    @MethodSource("quotedColumnPositions")
    void shouldRespectPositionForQuotedColumnNames(String sqlName, String name, String sqlAnchor,
                                                   String anchor, boolean first) {
        @SuppressWarnings("unchecked")
        Map<String, LinkedHashMap<String, String>> types =
                (Map<String, LinkedHashMap<String, String>>) ReflectionTestUtils.getField(mysqlReader, "dataTypeMap");
        LinkedHashMap<String, String> initial = new LinkedHashMap<>();
        initial.put(anchor, "int");
        initial.put("tail_col", "varchar");
        types.put("orders", initial);
        TapNewFieldEvent ddl = new TapNewFieldEvent();
        ddl.setTableId("orders");
        ddl.setOriginDDL("ALTER TABLE orders ADD COLUMN " + sqlName + " varchar(32) "
                + (first ? "FIRST" : "AFTER " + sqlAnchor));
        // CCJ's pos is append-only, so the original DDL must supply the physical position.
        ddl.field(new TapField(name, "varchar(32)").pos(3));
        ReflectionTestUtils.invokeMethod(mysqlReader, "applyDdlToCachedSchema", ddl, "test_db");
        org.junit.jupiter.api.Assertions.assertEquals(
                first ? List.of(name, anchor, "tail_col") : List.of(anchor, name, "tail_col"),
                new ArrayList<>(types.get("orders").keySet()));
        java.io.Serializable[] row = first
                ? new java.io.Serializable[]{"new value", 7, "tail value"}
                : new java.io.Serializable[]{7, "new value", "tail value"};
        Map<String, Object> decoded = ReflectionTestUtils.invokeMethod(mysqlReader, "convertRowToMap",
                row, types.get("orders"), java.util.Collections.emptyMap());
        org.junit.jupiter.api.Assertions.assertEquals("new value", decoded.get(name));
        org.junit.jupiter.api.Assertions.assertEquals(7, decoded.get(anchor));
        org.junit.jupiter.api.Assertions.assertEquals("tail value", decoded.get("tail_col"));
    }
    static Stream<Arguments> multiColumnPositions() {
        return Stream.of(
                Arguments.of("a INT, ADD COLUMN b INT AFTER id", List.of("id", "b", "tail_col", "a")),
                Arguments.of("a INT FIRST, ADD COLUMN b INT AFTER id", List.of("a", "id", "b", "tail_col")),
                Arguments.of("a INT AFTER id, ADD COLUMN b INT", List.of("id", "a", "tail_col", "b")),
                Arguments.of("a DECIMAL(10,2), ADD COLUMN b INT FIRST", List.of("b", "id", "tail_col", "a")),
                Arguments.of("a VARCHAR(64) DEFAULT ', ADD COLUMN fake INT FIRST', ADD COLUMN b INT AFTER id",
                        List.of("id", "b", "tail_col", "a")),
                Arguments.of("a INT /* , ADD COLUMN fake INT FIRST */, ADD COLUMN b INT AFTER /*anchor*/ id",
                        List.of("id", "b", "tail_col", "a")),
                Arguments.of("a INT,\nADD COLUMN b INT AFTER a", List.of("id", "tail_col", "a", "b")));
    }

    @ParameterizedTest
    @MethodSource("multiColumnPositions")
    void shouldDecodeRowsAfterMultipleAddClauses(String definitions, List<String> expectedOrder) {
        @SuppressWarnings("unchecked")
        Map<String, LinkedHashMap<String, String>> types =
                (Map<String, LinkedHashMap<String, String>>) ReflectionTestUtils.getField(mysqlReader, "dataTypeMap");
        LinkedHashMap<String, String> initial = new LinkedHashMap<>();
        initial.put("id", "int");
        initial.put("tail_col", "int");
        types.put("orders", initial);
        // CCJ can emit a separate event for each ADD, carrying the same original DDL
        // and an append position based on the original table for both columns.
        for (String name : List.of("a", "b")) {
            TapNewFieldEvent ddl = new TapNewFieldEvent();
            ddl.setTableId("orders");
            ddl.setOriginDDL("ALTER TABLE orders ADD COLUMN " + definitions);
            ddl.field(new TapField(name, "int").pos(3));
            ReflectionTestUtils.invokeMethod(mysqlReader, "applyDdlToCachedSchema", ddl, "test_db");
        }
        org.junit.jupiter.api.Assertions.assertEquals(expectedOrder, new ArrayList<>(types.get("orders").keySet()));
        java.io.Serializable[] row = expectedOrder.toArray(new java.io.Serializable[0]);
        Map<String, Object> decoded = ReflectionTestUtils.invokeMethod(mysqlReader, "convertRowToMap",
                row, types.get("orders"), java.util.Collections.emptyMap());
        for (String name : expectedOrder) {
            org.junit.jupiter.api.Assertions.assertEquals(name, decoded.get(name));
        }
    }


    @Test
    void partialUpdateStopsReaderBeforeMarker() throws Throwable {
        io.tapdata.pdk.apis.consumer.StreamReadConsumer consumer = mock(io.tapdata.pdk.apis.consumer.StreamReadConsumer.class);
        mysqlReader.init(null, tableMap, null, 1, consumer);
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.PARTIAL_UPDATE_ROWS_EVENT);
        java.util.concurrent.atomic.AtomicBoolean running = new java.util.concurrent.atomic.AtomicBoolean(true);
        try (org.mockito.MockedConstruction<BinaryLogClient> ignored = org.mockito.Mockito.mockConstruction(BinaryLogClient.class,
                (client, context) -> org.mockito.Mockito.doAnswer(call -> {
                    BinaryLogClient.EventListener listener = call.getArgument(0);
                    listener.onEvent(new Event(header, null));
                    return null;
                }).when(client).registerEventListener(org.mockito.Mockito.any()))) {
            org.junit.jupiter.api.Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> mysqlReader.startMiner(() -> running.getAndSet(false)));
            org.mockito.Mockito.verify(consumer, org.mockito.Mockito.never()).accept(org.mockito.Mockito.any(), org.mockito.Mockito.any());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"orders,false", "orders,true", "orders_out,false", "orders_out,true"})
    void foreignAddMustNotReorderSourceColumns(String destination, boolean varchar) throws Throwable {
        when(((MysqlConfig) ReflectionTestUtils.getField(mysqlReader, "mysqlConfig")).getDatabase()).thenReturn("src");
        mysqlReader.init(List.of("orders"), tableMap, null, 1, null);
        TapTable table = new TapTable("orders");
        table.add(new TapField("id", "int"));
        table.add(new TapField("v", varchar ? "varchar(30)" : "int"));
        when(tableMap.get("orders")).thenReturn(table);
        List<?> source = parseQuery("dst", "ALTER TABLE src.orders ADD COLUMN a INT FIRST, ADD COLUMN b INT AFTER id");
        org.junit.jupiter.api.Assertions.assertFalse(source.isEmpty());
        assertValues(2, varchar ? "add" : 102, 210, 220);
        for (String field : List.of("a", "b")) {
            List<?> target = parseQuery("src", "ALTER TABLE `dst`.`" + destination + "` ADD COLUMN " + field + " INT");
            org.junit.jupiter.api.Assertions.assertTrue(target.isEmpty());
        }
        if (varchar) {
            assertValues(10, "tail", null, null);
        } else {
            assertValues(10, 110, 701, 702);
        }
        org.junit.jupiter.api.Assertions.assertTrue(parseQuery("dst", "ALTER TABLE orders ADD COLUMN a INT").isEmpty());
    }

    private List<?> parseQuery(String database, String sql) {
        QueryEventData query = new QueryEventData();
        query.setDatabase(database);
        query.setSql(sql);
        return ReflectionTestUtils.invokeMethod(mysqlReader, "parseDdlEvents", new Event(new EventHeaderV4(), query));
    }

    private void assertValues(int id, java.io.Serializable v, Integer a, Integer b) {
        Map<?, ?> types = (Map<?, ?>) ReflectionTestUtils.getField(mysqlReader, "dataTypeMap");
        Map<String, Object> decoded = ReflectionTestUtils.invokeMethod(mysqlReader, "convertRowToMap",
                new java.io.Serializable[]{a, id, b, v}, types.get("orders"), java.util.Collections.emptyMap());
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("id", id);
        expected.put("v", v);
        expected.put("a", a);
        expected.put("b", b);
        org.junit.jupiter.api.Assertions.assertEquals(expected, decoded);
    }
}
