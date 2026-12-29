package io.tapdata.connector.doris;

import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for Doris table creation and table comment discovery. */
public class DorisConnectorCreateTableSqlTest {
    @Test
    void timeColumnFitsFractionalSecondsAndSignedDurations() {
        io.tapdata.entity.codec.TapCodecsRegistry registry = new io.tapdata.entity.codec.TapCodecsRegistry();
        connector.registerCapabilities(new io.tapdata.pdk.apis.functions.ConnectorFunctions(), registry);
        org.junit.jupiter.api.Assertions.assertEquals("varchar(32)", registry.getDataTypeByTapType(io.tapdata.entity.schema.type.TapTime.class));
    }

    private DorisConnector connector;
    private DorisConfig config;
    private final DorisJdbcContext jdbc = mock(DorisJdbcContext.class);
    private final Connection connection = mock(Connection.class);
    private final Statement statement = mock(Statement.class);
    private final ResultSet settings = mock(ResultSet.class);
    private final TapTable table = simpleTable("orders");

    @BeforeEach
    void setUp() throws Exception {
        connector = new DorisConnector();
        config = new DorisConfig();
        config.setBucket(2);
        config.setUniqueKeyType("Unique");
        config.setDuplicateKey(new ArrayList<>());
        config.setDistributedKey(new ArrayList<>());
        config.setTableProperties(new ArrayList<>());
        config.setSchema("test_db");
        setField(connector, "dorisConfig", config);
        setField(connector, "commonDbConfig", config);
        setField(connector, "commonSqlMaker", new DorisSqlMaker());
        setField(connector, "jdbcContext", jdbc);
        setField(connector, "dorisJdbcContext", jdbc);
        setField(connector, "tapLogger", mock(Log.class));
        when(jdbc.getConnection()).thenReturn(connection);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery("SELECT @@version_comment, @@sql_mode")).thenReturn(settings);
    }

    @DisplayName("empty tableProperties should omit the whole PROPERTIES() clause")
    @Test
    void shouldOmitPropertiesClauseWhenTablePropertiesIsEmpty() {
        config.setTableProperties(new ArrayList<>());

        String sql = connector.buildCreateTableSql(simpleTable("test_table"));

        assertTrue(sql.endsWith("BUCKETS 2"), "sql should end with BUCKETS clause, but was: " + sql);
        assertFalse(sql.contains("PROPERTIES("), "sql should not contain PROPERTIES(), but was: " + sql);
    }

    @DisplayName("non-empty tableProperties should keep the PROPERTIES() clause as before")
    @Test
    void shouldKeepPropertiesClauseWhenTablePropertiesIsNotEmpty() {
        config.setTableProperties(properties(
                property("replication_num", "3")));

        String sql = connector.buildCreateTableSql(simpleTable("test_table"));

        assertTrue(sql.contains("PROPERTIES(\"replication_num\"=\"3\")"), "sql should contain PROPERTIES clause, but was: " + sql);
    }

    @DisplayName("multiple tableProperties should be joined with comma as before")
    @Test
    void shouldJoinMultipleTablePropertiesWithComma() {
        config.setTableProperties(properties(
                property("replication_num", "3"),
                property("storage_medium", "SSD")));

        String sql = connector.buildCreateTableSql(simpleTable("test_table"));

        assertTrue(sql.contains("PROPERTIES(\"replication_num\"=\"3\", \"storage_medium\"=\"SSD\")"), "sql should contain joined PROPERTIES clause, but was: " + sql);
    }

    @Test
    void shouldEncodeDorisModesWithoutLosingOtherFlags() throws SQLException {
        assertEquals(1048576L, DorisConnector.sqlModeMask("NO_BACKSLASH_ESCAPES"));
        assertEquals(3145760L, DorisConnector.sqlModeMask(
                "NO_BACKSLASH_ESCAPES, ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES"));
        assertEquals(17179869184L, DorisConnector.sqlModeMask("REAL_AS_FLOAT"));
    }

    @Test
    void shouldRejectUnknownModeBeforeChangingTheSession() {
        assertThrows(SQLException.class, () -> DorisConnector.sqlModeMask("NO_BACKSLASH_ESCAPES,UNKNOWN_MODE"));
    }

    @Test
    void shouldEscapeTableCommentBetweenKeyAndDistribution() {
        TapTable table = simpleTable("test_table");
        table.setComment(" 订单's \"note\" \\n\\'\n\t\r\b\0\032 ");
        String sql = connector.buildCreateTableSql(table);
        assertTrue(sql.contains(") COMMENT ' 订单\\'s \"note\" \\\\n\\\\\\'\\n\\t\\r\\b\\0\\Z ' DISTRIBUTED BY HASH"), sql);
    }

    @Test
    void shouldOmitOnlyNullAndEmptyTableComments() {
        TapTable table = simpleTable("test_table");
        String original = connector.buildCreateTableSql(table);
        assertFalse(original.contains(" COMMENT "));
        table.setComment("");
        org.junit.jupiter.api.Assertions.assertEquals(original, connector.buildCreateTableSql(table));
        table.setComment("   ");
        assertTrue(connector.buildCreateTableSql(table).contains(" COMMENT '   ' "));
    }

    private void session(String version, String mode) throws SQLException {
        when(settings.next()).thenReturn(true);
        when(settings.getString(1)).thenReturn(version);
        when(settings.getString(2)).thenReturn(mode);
    }

    private void plannerEnabled(Boolean enabled) throws SQLException {
        ResultSet planner = mock(ResultSet.class);
        when(statement.executeQuery("SELECT @@enable_nereids_planner")).thenReturn(planner);
        when(planner.next()).thenReturn(enabled != null);
        when(planner.getBoolean(1)).thenReturn(Boolean.TRUE.equals(enabled));
    }

    private void create() throws SQLException {
        connector.createDorisTable(null, new TapCreateTableEvent().table(table));
    }

    @Test
    void emptyCommentUsesOrdinaryDdlWithoutSessionChanges() throws SQLException {
        table.setComment("");
        create();
        verify(jdbc).execute(connector.buildCreateTableSql(table));
        verify(jdbc, never()).getConnection();
    }

    @Test
    void escapedCommentPreservesStrictModeAndRestoresBackslashModeAfterCommit() throws SQLException {
        session("doris-2.1.9", "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES");
        table.setComment("customer's order");
        PreparedStatement change = mock(PreparedStatement.class);
        PreparedStatement restore = mock(PreparedStatement.class);
        when(connection.prepareStatement("SET SESSION sql_mode = ?")).thenReturn(change, restore);

        create();

        InOrder order = inOrder(change, statement, connection, restore);
        order.verify(change).setLong(1, 2097152L);
        order.verify(change).execute();
        order.verify(statement).execute(connector.buildCreateTableSql(table));
        order.verify(connection).commit();
        order.verify(restore).setLong(1, 3145728L);
        order.verify(restore).execute();
        order.verify(connection).close();
        verify(statement, never()).executeQuery("SELECT @@enable_nereids_planner");
    }

    @Test
    void failedCreateRestoresPlannerAndSqlModeBeforeReturningConnection() throws SQLException {
        session("Apache Doris version doris-2.1.0", "NO_BACKSLASH_ESCAPES");
        table.setComment("customer's order");
        plannerEnabled(true);
        PreparedStatement mode = mock(PreparedStatement.class);
        when(connection.prepareStatement("SET SESSION sql_mode = ?")).thenReturn(mode);
        String sql = connector.buildCreateTableSql(table);
        SQLException failure = new SQLException("DDL failed");
        when(statement.execute(sql)).thenThrow(failure);

        assertSame(failure, assertThrows(RuntimeException.class, this::create).getCause());

        InOrder order = inOrder(mode, statement, connection);
        order.verify(mode).setLong(1, 0L);
        order.verify(mode).execute();
        order.verify(statement).execute("SET SESSION enable_nereids_planner = false");
        order.verify(statement).execute(sql);
        order.verify(statement).execute("SET SESSION enable_nereids_planner = true");
        order.verify(mode).setLong(1, 1048576L);
        order.verify(mode).execute();
        order.verify(connection).close();
        verify(connection, never()).commit();
    }

    @Test
    void restoresEnabledPlannerBeforeCommitOnDoris210() throws SQLException {
        session("doris-2.1.0", "");
        plannerEnabled(true);
        table.setComment("订单");
        create();
        InOrder order = inOrder(statement, connection);
        order.verify(statement).execute("SET SESSION enable_nereids_planner = false");
        order.verify(statement).execute(connector.buildCreateTableSql(table));
        order.verify(statement).execute("SET SESSION enable_nereids_planner = true");
        order.verify(connection).commit();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(booleans = false)
    void leavesDisabledOrMissingPlannerAndPlainCommentModeUnchanged(Boolean enabled) throws SQLException {
        session("doris-2.1.0", "NO_BACKSLASH_ESCAPES");
        table.setComment("   ");
        plannerEnabled(enabled);
        create();
        verify(statement).executeQuery("SELECT @@enable_nereids_planner");
        verify(connection, never()).prepareStatement(anyString());
        verify(statement).execute(connector.buildCreateTableSql(table));
        verify(statement, never()).execute("SET SESSION enable_nereids_planner = true");
        verify(statement, never()).execute("SET SESSION enable_nereids_planner = false");
    }

    @Test
    void defaultModeDoesNotNeedSwitchingEvenForQuotes() throws SQLException {
        session(null, "");
        table.setComment("customer's order");
        create();
        verify(connection, never()).prepareStatement(anyString());
        verify(statement).execute(connector.buildCreateTableSql(table));
        verify(connection).commit();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void missingSqlModeStopsBeforeDdl(boolean hasRow) throws SQLException {
        when(settings.next()).thenReturn(hasRow);
        table.setComment("customer's order");
        RuntimeException error = assertThrows(RuntimeException.class, this::create);
        assertTrue(error.getCause() instanceof SQLException);
        verify(statement, never()).execute(anyString());
        verify(connection, never()).commit();
    }

    @Test
    void discoveryMatchesCommentsByNameWhenColumnsArriveInReverseOrder() throws SQLException {
        List<DataMap> rows = Arrays.asList(
                new DataMap().kv("tableName", "orders").kv("tableComment", " 订单's "),
                new DataMap().kv("tableName", "items").kv("tableComment", "   "));
        when(jdbc.queryTablesDesc(Arrays.asList("orders", "items")))
                .thenReturn(Arrays.asList(simpleTable("items"), table));
        List<TapTable> discovered = new ArrayList<>();
        connector.singleThreadDiscoverSchema(rows, discovered::addAll);
        assertEquals(2, discovered.size());
        assertEquals("   ", discovered.get(0).getComment());
        assertEquals(" 订单's ", discovered.get(1).getComment());
    }

    private TapTable simpleTable(String tableName) {
        TapTable tapTable = new TapTable(tableName);
        TapField field = new TapField("id", "VARCHAR");
        field.setDataType("VARCHAR");
        field.setPrimaryKeyPos(1);
        tapTable.add(field);
        return tapTable;
    }

    private LinkedHashMap<String, String> property(String key, String value) {
        LinkedHashMap<String, String> map = new LinkedHashMap<>();
        map.put("propKey", key);
        map.put("propValue", value);
        return map;
    }

    private List<LinkedHashMap<String, String>> properties(LinkedHashMap<String, String>... entries) {
        List<LinkedHashMap<String, String>> list = new ArrayList<>();
        java.util.Collections.addAll(list, entries);
        return list;
    }

    private void setField(Object target, String fieldName, Object value) throws Exception {
        Class<?> clazz = target.getClass();
        while (clazz != null) {
            try {
                Field field = clazz.getDeclaredField(fieldName);
                field.setAccessible(true);
                field.set(target, value);
                return;
            } catch (NoSuchFieldException e) {
                clazz = clazz.getSuperclass();
            }
        }
        throw new NoSuchFieldException("field not found: " + fieldName);
    }
}
