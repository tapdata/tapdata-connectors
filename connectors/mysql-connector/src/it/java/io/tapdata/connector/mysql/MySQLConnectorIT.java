package io.tapdata.connector.mysql;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.ConnectorTestContext;
import io.tapdata.it.UnderTest;
import io.tapdata.it.performance.PerformanceAdapter;
import io.tapdata.it.schema.TestDataType;
import io.tapdata.it.schema.TestFieldSpec;
import io.tapdata.it.schema.TestTableSpec;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.it.dbforge.DbForgeLeaseProvider;
import io.tapdata.it.tpcc.TpccAdapter;
import io.tapdata.it.tpcc.TpccConnectorIT;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class MySQLConnectorIT extends TpccConnectorIT {

    private DbForgeLeaseProvider dbForgeLeaseProvider;
    private DataMap dbForgeConnectionConfig;

    @Override
    protected PerformanceAdapter createPerformanceAdapter() {
        return new MySQLPerformanceAdapter(context.getConfig());
    }

    @Override
    protected TpccAdapter createTpccAdapter() {
        return new MySQLTpccAdapter(context.getConfig());
    }

    @Override
    protected TestTableSpec createTestTableSpec() {
        return TestTableSpec.builder()
                .tableName(TestTableSpec.randomTableName("TAP_MYSQL_IT_"))
                .addField(TestFieldSpec.builder().name("id").dataType("BIGINT").testDataType(TestDataType.BIGINT).primaryKey(true).build())
                .addField(TestFieldSpec.builder().name("c_int").dataType("INT").testDataType(TestDataType.INT).build())
                .addField(TestFieldSpec.builder().name("c_bigint").dataType("BIGINT").testDataType(TestDataType.BIGINT).build())
                .addField(TestFieldSpec.builder().name("c_varchar").dataType("VARCHAR(255)").testDataType(TestDataType.VARCHAR).build())
                .addField(TestFieldSpec.builder().name("c_decimal").dataType("DECIMAL(18,4)").testDataType(TestDataType.DECIMAL).build())
                .addField(TestFieldSpec.builder().name("c_double").dataType("DOUBLE").testDataType(TestDataType.DOUBLE).build())
                .build();
    }

    @Override
    protected long streamReadTimeoutSeconds() {
        return 90L;
    }

    @Override
    protected boolean waitForStreamReadCatchUp() {
        return false;
    }

    @Override
    protected void prepareStreamReadTable() throws Exception {
        Thread.sleep(20000L);
    }

    protected boolean supportsSourceDdlCapture() {
        return true;
    }

    /** Standard MySQL CDC uses the connector's normal binlog reader. */
    protected boolean highPerformanceCdcEnabled() {
        return false;
    }

    protected List<String> sourceDdlStatements(String table) {
        return List.of(
                "ALTER TABLE " + table + " ADD COLUMN c_ddl_probe varchar(64)",
                // TAP-13061 回归场景：多空格 ADD CONSTRAINT（旧版正则会误判为加列）
                "ALTER TABLE " + table + "  ADD  CONSTRAINT  chk_ddl_probe CHECK (c_ddl_probe IS NULL OR length(c_ddl_probe) < 100)",
                "ALTER TABLE " + table + " DROP CONSTRAINT chk_ddl_probe",
                "ALTER TABLE " + table + " CHANGE COLUMN c_ddl_probe c_ddl_probe_new varchar(64)",
                "ALTER TABLE " + table + " DROP COLUMN c_ddl_probe_new");
    }

    @Override
    protected String sourceDdlInterleaveDropFieldStatement(String table) {
        return "ALTER TABLE " + table + " DROP COLUMN c_ddl_probe";
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void defaultChangeSet() throws Throwable {
        checkDefaultChange(new TapAlterFieldAttributesEvent().defaultChange(ValueChange.create(7, 9)), "int", 9);
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void defaultChangeDrop() throws Throwable {
        checkDefaultChange(new TapAlterFieldAttributesEvent().defaultChange(ValueChange.create(7, null)), "int", null);
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void defaultChangeType() throws Throwable {
        checkDefaultChange(new TapAlterFieldAttributesEvent().dataType(ValueChange.create("int", "bigint")), "bigint", null);
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void defaultChangeCombined() throws Throwable {
        checkDefaultChange(new TapAlterFieldAttributesEvent().dataType(ValueChange.create("int", "bigint"))
                .defaultChange(ValueChange.create(7, 9)), "bigint", 9);
    }

    private void checkDefaultChange(TapAlterFieldAttributesEvent event, String expectedType,
                                    Integer expectedDefault) throws Throwable {
        String name = spec.getTableName();
        String table = qualified(name);
        boolean changesDefault = event.getDefaultChange() != null;
        boolean onlyDefault = changesDefault && event.getDataTypeChange() == null;
        String initial = (changesDefault ? " DEFAULT 7" : "") + (onlyDefault ? " COMMENT 'keep'" : "");
        execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, amount INT NULL" + initial + ")");
        try (Connection db = connection(); Statement sql = db.createStatement()) {
            event.setTableId(name);
            event.fieldName("amount");
            functions().getAlterFieldAttributesFunction().alterFieldAttributes(nodeContext(), event);
            try (java.sql.ResultSet column = sql.executeQuery("SHOW FULL COLUMNS FROM " + table + " LIKE 'amount'")) {
                assertTrue(column.next());
                assertEquals(expectedType, column.getString("Type").split("\\(")[0]);
                assertEquals("YES", column.getString("Null"));
                assertEquals(onlyDefault ? "keep" : "", column.getString("Comment"));
                assertEquals(expectedDefault == null ? null : expectedDefault.toString(), column.getString("Default"));
            }
            if (expectedDefault != null) {
                sql.executeUpdate("INSERT INTO " + table + " (id) VALUES (2)");
                try (java.sql.ResultSet row = sql.executeQuery("SELECT amount FROM " + table + " WHERE id=2")) {
                    assertTrue(row.next());
                    assertEquals(expectedDefault, row.getObject(1, Integer.class));
                }
            }
        }
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void modifyDatetimeWithCurrentTimestamp() throws Throwable {
        String name = spec.getTableName();
        String table = qualified(name);
        execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, created_at DATETIME NULL)");
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent().fieldName("created_at")
                .dataType(ValueChange.create("datetime", "datetime(3)"))
                .defaultChange(ValueChange.create(null, "CURRENT_TIMESTAMP"));
        event.setTableId(name);
        functions().getAlterFieldAttributesFunction().alterFieldAttributes(nodeContext(), event);
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet column = sql.executeQuery("SHOW FULL COLUMNS FROM " + table + " LIKE 'created_at'")) {
            assertTrue(column.next());
            assertEquals("datetime(3)", column.getString("Type"));
            assertEquals("CURRENT_TIMESTAMP(3)", column.getString("Default"));
        }
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void modifyNullableAndCommentWithoutDefault() throws Throwable {
        String name = spec.getTableName();
        String table = qualified(name);
        execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, amount INT NULL COMMENT 'old')");
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent().fieldName("amount")
                .dataType(ValueChange.create("int", "bigint"))
                .nullable(ValueChange.create(true, false))
                .comment(ValueChange.create("old", "updated"));
        event.setTableId(name);
        functions().getAlterFieldAttributesFunction().alterFieldAttributes(nodeContext(), event);
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet column = sql.executeQuery("SHOW FULL COLUMNS FROM " + table + " LIKE 'amount'")) {
            assertTrue(column.next());
            assertEquals("bigint", column.getString("Type").split("\\(")[0]);
            assertEquals("NO", column.getString("Null"));
            assertEquals("updated", column.getString("Comment"));
            assertNull(column.getString("Default"));
        }
    }

    @Test
    @UnderTest(value = "alterFieldAttributes", requiresVerifier = true)
    void modifyPrimaryKeyWithoutDefault() throws Throwable {
        String name = spec.getTableName();
        String table = qualified(name);
        execute("CREATE TABLE " + table + " (amount INT NOT NULL)");
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent().fieldName("amount")
                .dataType(ValueChange.create("int", "bigint"))
                .primaryChange(ValueChange.create(0, 1));
        event.setTableId(name);
        functions().getAlterFieldAttributesFunction().alterFieldAttributes(nodeContext(), event);
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet column = sql.executeQuery("SHOW FULL COLUMNS FROM " + table + " LIKE 'amount'")) {
            assertTrue(column.next());
            assertEquals("bigint", column.getString("Type").split("\\(")[0]);
            assertEquals("PRI", column.getString("Key"));
            assertNull(column.getString("Default"));
        }
    }

    @Test
    @UnderTest(value = "newField", requiresVerifier = true)
    void replayAfterCommittedAddBeforeCheckpoint() throws Throwable {
        String name = spec.getTableName();
        execute("CREATE TABLE " + qualified(name) + " (ID BIGINT PRIMARY KEY)");
        TapNewFieldEvent add = new TapNewFieldEvent().field(new TapField("F3", "decimal(5,2)"));
        add.setTableId(name);
        add.setExactlyOnceId("300_test_1");
        functions().getNewFieldFunction().newField(nodeContext(), add);
        execute("INSERT INTO " + qualified(name) + " VALUES (1, 12.34)");
        // A restart from the old source offset delivers the same event again.
        functions().getNewFieldFunction().newField(nodeContext(), add);
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet rows = sql.executeQuery("SELECT F3 FROM " + qualified(name) + " WHERE ID=1")) {
            assertTrue(rows.next());
            assertEquals(new BigDecimal("12.34"), rows.getBigDecimal(1));
        }
        TapNewFieldEvent conflict = new TapNewFieldEvent().field(new TapField("F3", "decimal(8,2)"));
        conflict.setTableId(name);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> functions().getNewFieldFunction().newField(nodeContext(), conflict));
    }

    @Test
    @UnderTest(value = "newField", requiresVerifier = true)
    void replayDecimalWithScaledDefault() throws Throwable {
        String name = spec.getTableName();
        execute("CREATE TABLE " + qualified(name) + " (ID BIGINT PRIMARY KEY)");
        TapField field = new TapField("C2", "decimal(20,8)");
        field.setNullable(true);
        field.setDefaultValue("123");
        TapNewFieldEvent add = new TapNewFieldEvent().field(field);
        add.setTableId(name);
        functions().getNewFieldFunction().newField(nodeContext(), add);
        execute("INSERT INTO " + qualified(name) + " (ID) VALUES (1)");
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet rows = sql.executeQuery("SHOW COLUMNS FROM " + qualified(name) + " LIKE 'C2'")) {
            assertTrue(rows.next());
            assertEquals("decimal(20,8)", rows.getString("Type"));
            assertEquals("YES", rows.getString("Null"));
            assertEquals("123.00000000", rows.getString("Default"));
        }
        functions().getNewFieldFunction().newField(nodeContext(), add);
        field.setDefaultValue("124");
        IllegalStateException conflict = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> functions().getNewFieldFunction().newField(nodeContext(), add));
        assertEquals("Conflicting target column " + name + ".C2", conflict.getMessage());
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet rows = sql.executeQuery("SELECT C2 FROM " + qualified(name) + " WHERE ID=1")) {
            assertTrue(rows.next());
            assertEquals(new BigDecimal("123.00000000"), rows.getBigDecimal(1));
        }
    }

    @Test
    @UnderTest(value = "discoverSchema", requiresVerifier = true)
    @UnderTest(value = "batchRead", requiresVerifier = true)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_discover_and_copy_mysql_view_snapshot() throws Throwable {
        String tableName = spec.getTableName();
        String viewName = tableName + "_view";
        String targetName = tableName + "_target";
        try {
            execute("CREATE TABLE " + qualified(tableName) + " (id BIGINT PRIMARY KEY, value VARCHAR(64) NOT NULL)");
            execute("INSERT INTO " + qualified(tableName) + " VALUES (1, 'from-view')");
            execute("CREATE VIEW " + qualified(viewName) + " AS SELECT id, value FROM " + qualified(tableName));
            execute("CREATE TABLE " + qualified(targetName) + " (id BIGINT PRIMARY KEY, value VARCHAR(64) NOT NULL)");

            List<TapTable> discovered = new ArrayList<>();
            ((MysqlConnector) context.getConnector()).discoverSchema(connectionContext(),
                    Collections.singletonList(viewName), 100, discovered::addAll);
            TapTable view = discovered.stream().filter(table -> viewName.equals(table.getId())).findFirst()
                    .orElseThrow(() -> new AssertionError("MySQL view was not discovered: " + viewName));
            assertEquals("view", view.getType());

            registerTable(view);
            List<Map<String, Object>> snapshot = batchReadAll(view);
            assertEquals("from-view", findRow(snapshot, 1L).get("value"));

            TapTable target = new TapTable(targetName)
                    .add(new TapField("id", "BIGINT").tapType(TapSimplify.tapNumber().bit(64)).isPrimaryKey(true).primaryKeyPos(1))
                    .add(new TapField("value", "VARCHAR(64)").tapType(TapSimplify.tapString()));
            registerTable(target);
            assertEquals(1L, writeInsertEventsViaEngineCodec(snapshot, target));
            assertEquals("from-view", findRow(batchReadAll(target), 1L).get("value"));
        } finally {
            execute("DROP VIEW IF EXISTS " + qualified(viewName));
            execute("DROP TABLE IF EXISTS " + qualified(targetName));
        }
    }

    @Test
    @UnderTest(value = "batchRead", requiresVerifier = true)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_round_trip_full_types_and_one_megabyte_fields() throws Throwable {
        String tableName = spec.getTableName();
        String text = String.join("", Collections.nCopies(131072, "mysql"));
        byte[] binary = binaryPayload();
        try (Connection connection = connection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + qualified(tableName) + " ("
                    + "id BIGINT PRIMARY KEY, c_char CHAR(10), c_varchar VARCHAR(255), c_text LONGTEXT, "
                    + "c_small SMALLINT, c_int INT, c_unsigned BIGINT UNSIGNED, c_decimal DECIMAL(18,4), "
                    + "c_double DOUBLE, c_bool BOOLEAN, c_date DATE, c_time TIME(6), c_datetime DATETIME(6), "
                    + "c_timestamp TIMESTAMP(6) NULL, c_blob LONGBLOB, c_json JSON)");
        }
        TapTable table = fullTypeTable(tableName);
        registerTable(table);
        insertFullTypeRow(tableName, 1L, text, binary);

        Map<String, Object> fullRow = findRow(batchReadAll(table), 1L);
        assertEquals(text, fullRow.get("c_text"));
        assertArrayEquals(binary, (byte[]) fullRow.get("c_blob"));
        assertEquals(new BigDecimal("18446744073709551615"), new BigDecimal(String.valueOf(fullRow.get("c_unsigned"))));

        Map<String, Object> target = new LinkedHashMap<>(fullRow);
        target.put("id", 2L);
        assertEquals(1L, writeInsertEventsViaEngineCodec(Collections.singletonList(target), table));
        Map<String, Object> written = findRow(batchReadAll(table), 2L);
        assertEquals(text, written.get("c_text"));
        assertArrayEquals(binary, (byte[]) written.get("c_blob"));

        Capture capture = startCapture(table, currentOffset());
        try {
            insertFullTypeRow(tableName, 3L, text, binary);
            waitForIds(capture, 3L);
            Map<String, Object> streamed = capture.rows.stream().filter(row -> id(row) == 3L).findFirst()
                    .orElseThrow(() -> new AssertionError("missing MySQL full-type CDC row"));
            assertEquals(text, textValue(streamed.get("c_text")));
            assertArrayEquals(binary, (byte[]) streamed.get("c_blob"));
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @UnderTest("getStreamOffset")
    void should_resume_from_saved_offset() throws Throwable {
        String tableName = spec.getTableName();
        createTransactionTable(tableName);
        TapTable table = transactionTable(tableName);
        registerTable(table);
        Object savedOffset = currentOffset();
        execute("INSERT INTO " + qualified(tableName) + " VALUES (91, 'written-while-stopped')");
        Capture capture = startCapture(table, savedOffset);
        try {
            waitForIds(capture, 91L);
            assertNotNull(capture.lastOffset.get(), "stream callback should provide a resumable offset");
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @UnderTest(value = "cdcEventCapabilities", requiresVerifier = true)
    void should_probe_before_start_and_compare_with_real_changes() throws Throwable {
        String table = spec.getTableName();
        String other = table + "_Other";
        createTransactionTable(table);
        createTransactionTable(other);
        try {
            ConnectorFunctions cold = new ConnectorFunctions();
            new MysqlConnector().registerCapabilities(cold, TapCodecsRegistry.create());
            assertNotNull(cold.getCdcEventCapabilitiesFunction());
            DataMap config = DataMap.create();
            config.putAll(context.getConfig());
            TapConnectorContext input = new TapConnectorContext(loadSpecification("mysql-spec.json"),
                    config, DataMap.create(), new TapLog());
            List<String> tables = List.of(table, other);
            CdcStartPosition latest = new CdcStartPosition(CdcStartPositionKind.LATEST, null, null);
            CdcEventCapabilitiesRequest request = new CdcEventCapabilitiesRequest(tables, CdcEventCapabilitiesRequest.STREAM_READ, latest, Map.of());
            CdcEventCapabilitiesResult both = cold.getCdcEventCapabilitiesFunction().probe(input, request);
            assertEquals(1, both.getSchemaVersion());
            assertTrue(both.getTableOverrides().isEmpty());
            assertEvidence(both.getDefaultCapabilities(), CdcEventEmission.SUPPORTED);
            try (Connection db = connection()) {
                if (db.getMetaData().getDatabaseMajorVersion() >= 8) {
                    execute("ALTER TABLE " + qualified(other) + " ADD COLUMN doc JSON");
                    CdcEventCapabilitiesResult withJson = cold.getCdcEventCapabilitiesFunction().probe(input, request);
                    assertEvidence(withJson.getDefaultCapabilities(), CdcEventEmission.SUPPORTED);
                    Map<String, CdcEventCapability> json = withJson.getTableOverrides().get(other);
                    assertNotNull(json);
                    assertEquals(CdcEventEmission.UNKNOWN, json.get("UPDATE").getEmission());
                    assertEquals(CdcEventEmission.SUPPORTED, json.get("DELETE").getEmission());
                    assertEquals(CdcBeforeImage.UNKNOWN, json.get("UPDATE").getBefore());
                    assertEquals(CdcBeforeImage.UNKNOWN, json.get("DELETE").getBefore());
                }
            }
            execute("DROP TABLE " + qualified(other));
            execute("CREATE TABLE " + qualified(other) + " (tenant_id INT, order_no INT, PRIMARY KEY(tenant_id,order_no))");
            CdcEventCapabilitiesResult keys = cold.getCdcEventCapabilitiesFunction().probe(input, request);
            assertEvidence(keys.getDefaultCapabilities(), CdcEventEmission.SUPPORTED);
            assertEquals(Set.of(other), keys.getTableOverrides().keySet());
            for (String op : List.of("UPDATE", "DELETE")) {
                CdcEventCapability event = keys.getTableOverrides().get(other).get(op);
                assertEquals(CdcEventEmission.SUPPORTED, event.getEmission());
                assertEquals(CdcBeforeImage.FULL, event.getBefore());
            }
            execute("ALTER TABLE " + qualified(other) + " ADD COLUMN label VARCHAR(50)");
            CdcEventCapabilitiesResult changed = cold.getCdcEventCapabilitiesFunction().probe(input, request);
            assertTrue(changed.getTableOverrides().isEmpty());
            assertEvidence(changed.getDefaultCapabilities(), CdcEventEmission.SUPPORTED);
            execute("DROP TABLE " + qualified(other));
            CdcEventCapabilitiesResult mixed = cold.getCdcEventCapabilitiesFunction().probe(input, request);
            assertEvidence(mixed.getDefaultCapabilities(), CdcEventEmission.SUPPORTED);
            assertEquals(Set.of(other), mixed.getTableOverrides().keySet());
            assertEvidence(mixed.getTableOverrides().get(other), CdcEventEmission.UNKNOWN);
            CdcEventCapabilitiesResult missing = cold.getCdcEventCapabilitiesFunction().probe(input,
                    new CdcEventCapabilitiesRequest(List.of(other), request.getReadVariant(), latest, Map.of()));
            assertEvidence(missing.getDefaultCapabilities(), CdcEventEmission.UNKNOWN);
            assertTrue(missing.getTableOverrides().isEmpty());
            for (CdcStartPosition position : List.of(new CdcStartPosition(CdcStartPositionKind.EARLIEST, null, null),
                    new CdcStartPosition(CdcStartPositionKind.TIMESTAMP, 0L, null))) {
                assertEvidence(cold.getCdcEventCapabilitiesFunction().probe(input, new CdcEventCapabilitiesRequest(
                        List.of(table), request.getReadVariant(), position, Map.of())).getDefaultCapabilities(),
                        CdcEventEmission.SUPPORTED);
            }
            assertTrue(input.getNodeConfig().isEmpty());
            assertEquals(context.getConfig(), config);

            TapTable model = transactionTable(table);
            registerTable(model);
            execute("INSERT INTO " + qualified(table) + " VALUES (101, 'u-old'), (102, 'd-old')");
            Object start = functions().getTimestampToStreamOffsetFunction().timestampToStreamOffset(nodeContext(), null);
            Capture capture = startCapture(model, start);
            try {
                execute("UPDATE " + qualified(table) + " SET value='changed' WHERE id=101");
                execute("DELETE FROM " + qualified(table) + " WHERE id=102");
                execute("INSERT INTO " + qualified(table) + " VALUES (103, 'marker')");
                waitForIds(capture, 103L);
                TapUpdateRecordEvent update = eventForRow(capture, TapUpdateRecordEvent.class, 101L);
                TapDeleteRecordEvent delete = eventForRow(capture, TapDeleteRecordEvent.class, 102L);
                assertNotNull(update);
                assertNotNull(delete);
                assertEquals("u-old", value(update.getBefore(), "value"));
                assertEquals("d-old", value(delete.getBefore(), "value"));
                Object saved = capture.lastOffset.get();
                assertNotNull(saved);
                CdcStartPosition resume = new CdcStartPosition(CdcStartPositionKind.RESUME, null, saved);
                for (Map<String, Object> options : List.of(Map.<String, Object>of(),
                        Map.<String, Object>of("cutoffEpochMillis", System.currentTimeMillis()))) {
                    CdcEventCapabilitiesResult result = cold.getCdcEventCapabilitiesFunction().probe(input,
                            new CdcEventCapabilitiesRequest(List.of(table), request.getReadVariant(), resume, options));
                    assertEvidence(result.getDefaultCapabilities(), CdcEventEmission.SUPPORTED);
                }
            } finally {
                capture.stop();
            }
        } finally {
            execute("DROP TABLE IF EXISTS " + qualified(other));
        }
    }

    private static void assertEvidence(Map<String, CdcEventCapability> events, CdcEventEmission emission) {
        assertEquals(Set.of("UPDATE", "DELETE"), events.keySet());
        for (CdcEventCapability event : events.values()) {
            assertEquals(emission, event.getEmission());
            assertEquals(CdcBeforeImage.UNKNOWN, event.getBefore());
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_stream_insert_update_and_delete() throws Throwable {
        String tableName = spec.getTableName();
        createTransactionTable(tableName);
        TapTable table = transactionTable(tableName);
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try {
            execute("INSERT INTO " + qualified(tableName) + " VALUES (81, 'inserted')");
            waitForIds(capture, 81L);
            execute("UPDATE " + qualified(tableName) + " SET value='updated' WHERE id=81");
            execute("DELETE FROM " + qualified(tableName) + " WHERE id=81");
            waitForMutationEvents(capture, 81L);
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @DisplayName("MySQL composite ADD with multiple columns emits a valid DDL event")
    void should_stream_composite_add_columns_ddl() throws Throwable {
        String tableName = spec.getTableName();
        createTransactionTable(tableName);
        TapTable table = transactionTable(tableName);
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try {
            execute("ALTER TABLE " + qualified(tableName)
                    + " ADD COLUMN c_composite_a VARCHAR(40) NULL,"
                    + " ADD COLUMN c_composite_b BIGINT NULL");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(streamReadTimeoutSeconds());
            while (System.nanoTime() < deadline && !hasCompositeAddEvent(capture.events)) {
                Thread.sleep(50L);
            }
            List<TapEvent> events;
            synchronized (capture.events) {
                events = new ArrayList<>(capture.events);
            }
            List<TapDDLEvent> ddlEvents = new ArrayList<>();
            for (TapEvent event : events) {
                if (event instanceof TapDDLEvent) ddlEvents.add((TapDDLEvent) event);
            }
            assertTrue(hasCompositeAddEvent(capture.events),
                    "expected a valid TapDDLEvent containing both added columns; received: " + events);
            List<TapNewFieldEvent> addEvents = events.stream()
                    .filter(TapNewFieldEvent.class::isInstance).map(TapNewFieldEvent.class::cast)
                    .collect(Collectors.toList());
            assertFalse(addEvents.isEmpty(), "composite add should produce TapNewFieldEvent instances");
            assertTrue(ddlEvents.containsAll(addEvents), "each added column must be delivered as a TapDDLEvent");
            assertEquals(Set.of("c_composite_a", "c_composite_b"), compositeAddedFieldNames(events),
                    "the composite DDL events should collectively contain exactly the two added columns");
        } finally {
            capture.stop();
        }
    }

    private boolean hasCompositeAddEvent(List<TapEvent> events) {
        Set<String> names = compositeAddedFieldNames(events);
        return names.contains("c_composite_a") && names.contains("c_composite_b");
    }

    private Set<String> compositeAddedFieldNames(List<TapEvent> events) {
        synchronized (events) {
            return events.stream().filter(TapNewFieldEvent.class::isInstance)
                    .map(TapNewFieldEvent.class::cast)
                    .flatMap(event -> event.getNewFields().stream())
                    .map(TapField::getName).map(String::toLowerCase).collect(Collectors.toSet());
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @DisplayName("Layer3 no-primary-key rows preserve nulls across CDC")
    void should_stream_no_primary_key_rows_with_null_fields() throws Throwable {
        String tableName = spec.getTableName();
        execute("CREATE TABLE " + qualified(tableName)
                + " (id BIGINT NULL, name VARCHAR(64) NULL, note TEXT NULL)");
        TapTable table = new TapTable(tableName)
                .add(new TapField("id", "BIGINT").tapType(TapSimplify.tapNumber().bit(64)))
                .add(new TapField("name", "VARCHAR(64)").tapType(TapSimplify.tapString()))
                .add(new TapField("note", "TEXT").tapType(TapSimplify.tapString()));
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try {
            execute("INSERT INTO " + qualified(tableName) + " VALUES (101, NULL, 'created')");
            execute("UPDATE " + qualified(tableName) + " SET name='updated', note=NULL WHERE id=101");
            execute("DELETE FROM " + qualified(tableName) + " WHERE id=101");
            waitForNoPrimaryKeyMutations(capture, 101L);
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @DisplayName("Layer3 source DDL emits add, alter, rename, and drop events")
    void should_stream_supported_source_ddl_events() throws Throwable {
        String tableName = spec.getTableName();
        execute("CREATE TABLE " + qualified(tableName)
                + " (id BIGINT PRIMARY KEY, value VARCHAR(32) NULL, obsolete_col VARCHAR(32) NULL)");
        TapTable table = new TapTable(tableName)
                .add(new TapField("id", "BIGINT").tapType(TapSimplify.tapNumber().bit(64)).isPrimaryKey(true).primaryKeyPos(1))
                .add(new TapField("value", "VARCHAR(32)").tapType(TapSimplify.tapString()))
                .add(new TapField("obsolete_col", "VARCHAR(32)").tapType(TapSimplify.tapString()));
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try {
            execute("ALTER TABLE " + qualified(tableName) + " ADD added_col VARCHAR(32) DEFAULT 'layer3'");
            execute("ALTER TABLE " + qualified(tableName) + " MODIFY value VARCHAR(128) NOT NULL");
            execute("ALTER TABLE " + qualified(tableName) + " CHANGE added_col renamed_col VARCHAR(64) NULL");
            execute("ALTER TABLE " + qualified(tableName) + " DROP COLUMN obsolete_col");
            waitForSourceDdlEvents(capture);
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_apply_commit_rollback_savepoint_and_uncommitted_rules() throws Throwable {
        String tableName = spec.getTableName();
        createTransactionTable(tableName);
        TapTable table = transactionTable(tableName);
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try (Connection connection = connection(); PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + qualified(tableName) + " VALUES (?, ?)")) {
            connection.setAutoCommit(false);
            insert(statement, 1L, "committed");
            connection.commit();
            insert(statement, 2L, "rolled-back");
            connection.rollback();
            insert(statement, 3L, "before-savepoint");
            java.sql.Savepoint savepoint = connection.setSavepoint("SP_PARTIAL");
            insert(statement, 4L, "after-savepoint");
            connection.rollback(savepoint);
            connection.commit();
            insert(statement, 5L, "uncommitted");
            waitForIds(capture, 1L, 3L);
            Thread.sleep(3000L);
            assertFalse(capture.ids.contains(2L));
            assertFalse(capture.ids.contains(4L));
            assertFalse(capture.ids.contains(5L));
            connection.rollback();
        } finally {
            capture.stop();
        }
    }

    @Test
    @Tag("long-transaction")
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_stream_large_committed_transaction() throws Throwable {
        int rows = Integer.getInteger("transaction.long.rows", 10000);
        String tableName = spec.getTableName();
        createTransactionTable(tableName);
        TapTable table = transactionTable(tableName);
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try (Connection connection = connection(); PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + qualified(tableName) + " VALUES (?, ?)")) {
            connection.setAutoCommit(false);
            for (int row = 1; row <= rows; row++) {
                statement.setLong(1, row);
                statement.setString(2, "long-" + row);
                statement.addBatch();
                if (row % 1000 == 0) statement.executeBatch();
            }
            statement.executeBatch();
            connection.commit();
            waitForCount(capture, rows, 600);
            assertEquals(rows, capture.ids.size());
        } finally {
            capture.stop();
        }
    }

    private TapTable fullTypeTable(String tableName) {
        return new TapTable(tableName)
                .add(new TapField("id", "BIGINT").tapType(TapSimplify.tapNumber().bit(64)).isPrimaryKey(true).primaryKeyPos(1))
                .add(new TapField("c_char", "CHAR(10)").tapType(TapSimplify.tapString()))
                .add(new TapField("c_varchar", "VARCHAR(255)").tapType(TapSimplify.tapString()))
                .add(new TapField("c_text", "LONGTEXT").tapType(TapSimplify.tapString()))
                .add(new TapField("c_small", "SMALLINT").tapType(TapSimplify.tapNumber().bit(16)))
                .add(new TapField("c_int", "INT").tapType(TapSimplify.tapNumber().bit(32)))
                .add(new TapField("c_unsigned", "BIGINT UNSIGNED").tapType(TapSimplify.tapNumber().fixed(true).precision(20).scale(0)))
                .add(new TapField("c_decimal", "DECIMAL(18,4)").tapType(TapSimplify.tapNumber().fixed(true).precision(18).scale(4)))
                .add(new TapField("c_double", "DOUBLE").tapType(TapSimplify.tapNumber().bit(64)))
                .add(new TapField("c_bool", "BOOLEAN").tapType(TapSimplify.tapBoolean()))
                .add(new TapField("c_date", "DATE").tapType(TapSimplify.tapDate()))
                .add(new TapField("c_time", "TIME(6)").tapType(TapSimplify.tapTime()))
                .add(new TapField("c_datetime", "DATETIME(6)").tapType(TapSimplify.tapDateTime()))
                .add(new TapField("c_timestamp", "TIMESTAMP(6)").tapType(TapSimplify.tapDateTime()))
                .add(new TapField("c_blob", "LONGBLOB").tapType(TapSimplify.tapBinary()))
                .add(new TapField("c_json", "JSON").tapType(TapSimplify.tapString()));
    }

    private void insertFullTypeRow(String tableName, long rowId, String text, byte[] binary) throws Exception {
        try (Connection connection = connection(); PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + qualified(tableName) + " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            statement.setLong(1, rowId);
            statement.setString(2, "char-value");
            statement.setString(3, "varchar-value");
            statement.setString(4, text);
            statement.setShort(5, (short) 12);
            statement.setInt(6, 123456);
            statement.setBigDecimal(7, new BigDecimal("18446744073709551615"));
            statement.setBigDecimal(8, new BigDecimal("1234567890.1234"));
            statement.setDouble(9, 2.7182818D);
            statement.setBoolean(10, true);
            statement.setDate(11, java.sql.Date.valueOf("2026-09-13"));
            statement.setTime(12, java.sql.Time.valueOf("13:45:00"));
            statement.setTimestamp(13, java.sql.Timestamp.valueOf("2026-09-13 13:45:00.123456"));
            statement.setTimestamp(14, java.sql.Timestamp.valueOf("2026-09-13 13:45:00.123456"));
            statement.setBytes(15, binary);
            statement.setString(16, "{\"user\":\"tapdata\",\"active\":true}");
            statement.executeUpdate();
        }
    }

    private Map<String, Object> findRow(List<Map<String, Object>> rows, long rowId) {
        return rows.stream().filter(row -> id(row) == rowId).findFirst()
                .orElseThrow(() -> new AssertionError("missing row " + rowId));
    }

    private long id(Map<String, Object> row) {
        Object value = row.get("id");
        if (value == null) value = row.get("ID");
        return value instanceof Number ? ((Number) value).longValue() : Long.parseLong(String.valueOf(value));
    }

    private byte[] binaryPayload() {
        byte[] bytes = new byte[1024 * 1024];
        for (int index = 0; index < bytes.length; index++) bytes[index] = (byte) (index % 251);
        return bytes;
    }

    private String textValue(Object value) {
        return value instanceof byte[] ? new String((byte[]) value, StandardCharsets.UTF_8) : String.valueOf(value);
    }

    private void createTransactionTable(String tableName) throws Exception {
        execute("CREATE TABLE " + qualified(tableName) + " (id BIGINT PRIMARY KEY, value VARCHAR(100))");
    }

    private TapTable transactionTable(String tableName) {
        return new TapTable(tableName)
                .add(new TapField("id", "BIGINT").tapType(TapSimplify.tapNumber().bit(64)).isPrimaryKey(true).primaryKeyPos(1))
                .add(new TapField("value", "VARCHAR(100)").tapType(TapSimplify.tapString()));
    }

    @Test
    @UnderTest(value = "newField", requiresVerifier = true)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_preserve_model_history_and_rows_after_add_default() throws Throwable {
        String name = spec.getTableName();
        execute("CREATE TABLE " + qualified(name)
                + " (ID BIGINT PRIMARY KEY, NAME VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, C1 INT NOT NULL)");
        execute("INSERT INTO " + qualified(name) + " VALUES (1, 'A_1', 1)");
        TapField column = new TapField("C2", "INT").tapType(TapSimplify.tapNumber().bit(32)).defaultValue(123);
        TapNewFieldEvent add = new TapNewFieldEvent().field(column);
        add.setTableId(name);
        functions().getNewFieldFunction().newField(nodeContext(), add);

        List<TapTable> tables = new ArrayList<>();
        ((MysqlConnector) context.getConnector()).discoverSchema(connectionContext(),
                Collections.singletonList(name), 100, tables::addAll);
        TapTable table = tables.get(0);
        assertEquals("utf8mb4_bin", table.getTableAttr().get(MysqlMaker.columnCollationKey("NAME")));
        assertHistoryKeys(table);
        registerTable(table);
        List<Map<String, Object>> inserts = new ArrayList<>();
        for (long id = 100; id < 200; id++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", id);
            row.put("NAME", "A_1");
            row.put("C1", 1);
            row.put("C2", 111);
            inserts.add(row);
        }
        assertEquals(100L, writeInsertEventsViaEngineCodec(inserts, table));
        try (Connection db = connection(); Statement sql = db.createStatement();
             java.sql.ResultSet rows = sql.executeQuery("SELECT ID, NAME, C1, C2 FROM " + qualified(name) + " ORDER BY ID")) {
            for (int i = 0; i <= 100; i++) {
                assertTrue(rows.next());
                assertEquals(i == 0 ? 1 : 99 + i, rows.getLong(1));
                assertEquals("A_1", rows.getString(2));
                assertEquals(1, rows.getInt(3));
                assertEquals(i == 0 ? 123 : 111, rows.getInt(4));
            }
            assertFalse(rows.next());
        }
    }

    private static void assertHistoryKeys(TapTable table) {
        assertNotNull(table.getTableAttr());
        for (String key : table.getTableAttr().keySet()) {
            assertFalse(key.contains(".") || key.startsWith("$"), "Unsafe model history key " + key);
        }
    }

    @Test
    @UnderTest(value = "discoverSchema", requiresVerifier = true)
    void preservesColumnCollations() throws Throwable {
        String source = spec.getTableName();
        String target = source + "_copy";
        try {
            execute("CREATE TABLE " + qualified(source) + " (id INT PRIMARY KEY, "
                    + "`a.b` VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_bin, "
                    + "a_b VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci)");
            List<TapTable> tables = new ArrayList<>();
            ((MysqlConnector) context.getConnector()).discoverSchema(connectionContext(),
                    Collections.singletonList(source), 100, tables::addAll);
            TapTable table = tables.get(0);
            assertHistoryKeys(table);
            table.setId(target);
            io.tapdata.entity.event.ddl.table.TapCreateTableEvent create = new io.tapdata.entity.event.ddl.table.TapCreateTableEvent();
            create.setTable(table);
            try (Connection db = connection(); Statement sql = db.createStatement()) {
                sql.execute(new MysqlMaker().createTable(nodeContext(), create, db.getMetaData().getDatabaseProductVersion())[0]);
                try (java.sql.ResultSet rows = sql.executeQuery("SELECT CHARACTER_SET_NAME, COLLATION_NAME "
                        + "FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='" + target
                        + "' AND column_name IN ('a.b','a_b') ORDER BY ordinal_position")) {
                    assertTrue(rows.next());
                    assertEquals("latin1", rows.getString(1));
                    assertEquals("latin1_bin", rows.getString(2));
                    assertTrue(rows.next());
                    assertEquals("utf8mb4", rows.getString(1));
                    assertEquals("utf8mb4_unicode_ci", rows.getString(2));
                }
            }
        } finally {
            execute("DROP TABLE IF EXISTS " + qualified(target));
            execute("DROP TABLE IF EXISTS " + qualified(source));
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void rejectsPartialJsonBeforeMarker() throws Throwable {
        String name = spec.getTableName();
        try (Connection db = connection(); Statement sql = db.createStatement()) {
            org.junit.jupiter.api.Assumptions.assumeTrue(db.getMetaData().getDatabaseMajorVersion() == 8
                    && !db.getMetaData().getDatabaseProductVersion().contains("MariaDB"));
            sql.execute("CREATE TABLE " + qualified(name) + " (id BIGINT PRIMARY KEY, label JSON)");
            sql.execute("INSERT INTO " + qualified(name) + " VALUES (101,JSON_OBJECT('a',1,'b',2))");
            List<TapTable> tables = new ArrayList<>();
            ((MysqlConnector) context.getConnector()).discoverSchema(connectionContext(),
                    Collections.singletonList(name), 100, tables::addAll);
            registerTable(tables.get(0));
            Capture capture = startCapture(tables.get(0), currentOffset());
            try {
                sql.execute("SET SESSION binlog_row_image='FULL'");
                sql.execute("SET SESSION binlog_row_value_options='PARTIAL_JSON'");
                String other = qualified(name + "_other");
                try {
                    sql.execute("CREATE TABLE " + other + " LIKE " + qualified(name));
                    sql.execute("INSERT INTO " + other + " SELECT * FROM " + qualified(name));
                    sql.execute("UPDATE " + other + " SET label=JSON_SET(label,'$.a',4) WHERE id=101");
                    sql.execute("INSERT INTO " + qualified(name) + " VALUES (333,NULL)");
                    waitForIds(capture, 333L);
                } finally {
                    sql.execute("DROP TABLE IF EXISTS " + other);
                }
                sql.execute("UPDATE " + qualified(name) + " SET label=JSON_SET(label,'$.a',5) WHERE id=101");
                sql.execute("INSERT INTO " + qualified(name) + " VALUES (777,NULL)");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(streamReadTimeoutSeconds());
                while (capture.error.get() == null && !capture.ids.contains(777L) && System.nanoTime() < deadline) {
                    Thread.sleep(100);
                }
                assertFalse(capture.ids.contains(777L), "Reader skipped partial update");
                Throwable error = capture.error.get();
                while (error != null && !String.valueOf(error.getMessage()).contains("PARTIAL_JSON")) {
                    error = error.getCause();
                }
                assertNotNull(error, "Expected explicit PARTIAL_JSON error, received " + capture.error.get());
            } finally {
                capture.stop();
            }
        }
    }

    private Capture startCapture(TapTable table, Object offset) throws InterruptedException {
        Capture capture = new Capture();
        capture.consumer = StreamReadConsumer.create((events, callbackOffset) -> {
            capture.events.addAll(events);
            for (TapEvent event : events) {
                if (event instanceof TapInsertRecordEvent) {
                    Map<String, Object> row = ((TapInsertRecordEvent) event).getAfter();
                    capture.rows.add(row);
                    capture.ids.add(id(row));
                }
            }
            capture.lastOffset.set(callbackOffset);
        });
        capture.thread = new Thread(() -> {
            try {
                functions().getStreamReadFunction().streamRead(nodeContext(), Collections.singletonList(table.getId()), offset, 100, capture.consumer);
            } catch (Throwable throwable) {
                capture.error.set(throwable);
            }
        }, "tap-it-mysql-special-stream");
        capture.thread.setDaemon(true);
        capture.thread.start();
        Thread.sleep(20000L);
        return capture;
    }

    private void waitForMutationEvents(Capture capture, long rowId) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            TapUpdateRecordEvent update = capture.events.stream()
                    .filter(TapUpdateRecordEvent.class::isInstance)
                    .map(TapUpdateRecordEvent.class::cast)
                    .filter(event -> id(event.getAfter()) == rowId)
                    .findFirst().orElse(null);
            TapDeleteRecordEvent delete = capture.events.stream()
                    .filter(TapDeleteRecordEvent.class::isInstance)
                    .map(TapDeleteRecordEvent.class::cast)
                    .filter(event -> id(event.getBefore()) == rowId)
                    .findFirst().orElse(null);
            if (update != null && delete != null) {
                assertEquals("updated", update.getAfter().get("value"));
                assertEquals("updated", delete.getBefore().get("value"));
                return;
            }
            Thread.sleep(250L);
        }
        assertNull(capture.error.get(), () -> "MySQL stream failed: " + capture.error.get());
        throw new AssertionError("missing MySQL UPDATE or DELETE event for row " + rowId);
    }

    private void waitForNoPrimaryKeyMutations(Capture capture, long rowId) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            TapInsertRecordEvent insert = eventForRow(capture, TapInsertRecordEvent.class, rowId);
            TapUpdateRecordEvent update = eventForRow(capture, TapUpdateRecordEvent.class, rowId);
            TapDeleteRecordEvent delete = eventForRow(capture, TapDeleteRecordEvent.class, rowId);
            if (insert != null && update != null && delete != null) {
                assertNull(value(insert.getAfter(), "name"));
                assertEquals("updated", value(update.getAfter(), "name"));
                assertNull(value(update.getAfter(), "note"));
                assertEquals("updated", value(delete.getBefore(), "name"));
                return;
            }
            Thread.sleep(250L);
        }
        assertNull(capture.error.get(), () -> "MySQL stream failed: " + capture.error.get());
        throw new AssertionError("missing no-primary-key CDC mutations for row " + rowId);
    }

    private void waitForSourceDdlEvents(Capture capture) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            boolean add = capture.events.stream().anyMatch(TapNewFieldEvent.class::isInstance);
            boolean alter = capture.events.stream().anyMatch(TapAlterFieldAttributesEvent.class::isInstance);
            boolean rename = capture.events.stream().anyMatch(TapAlterFieldNameEvent.class::isInstance);
            boolean drop = capture.events.stream().anyMatch(TapDropFieldEvent.class::isInstance);
            if (add && alter && rename && drop) {
                return;
            }
            Thread.sleep(250L);
        }
        assertNull(capture.error.get(), () -> "MySQL stream failed: " + capture.error.get());
        assertTrue(capture.events.stream().anyMatch(TapNewFieldEvent.class::isInstance), "missing add-field DDL event");
        assertTrue(capture.events.stream().anyMatch(TapAlterFieldAttributesEvent.class::isInstance), "missing alter-field DDL event");
        assertTrue(capture.events.stream().anyMatch(TapAlterFieldNameEvent.class::isInstance), "missing rename-field DDL event");
        assertTrue(capture.events.stream().anyMatch(TapDropFieldEvent.class::isInstance), "missing drop-field DDL event");
    }

    private <T extends TapEvent> T eventForRow(Capture capture, Class<T> eventType, long rowId) {
        return capture.events.stream()
                .filter(eventType::isInstance)
                .map(eventType::cast)
                .filter(event -> id(eventRow(event)) == rowId)
                .findFirst()
                .orElse(null);
    }

    private Map<String, Object> eventRow(TapEvent event) {
        if (event instanceof TapInsertRecordEvent) {
            return ((TapInsertRecordEvent) event).getAfter();
        }
        if (event instanceof TapUpdateRecordEvent) {
            return ((TapUpdateRecordEvent) event).getAfter();
        }
        return ((TapDeleteRecordEvent) event).getBefore();
    }

    private Object value(Map<String, Object> row, String fieldName) {
        Object result = row.get(fieldName);
        return result != null || row.containsKey(fieldName) ? result : row.get(fieldName.toUpperCase());
    }

    private void waitForIds(Capture capture, long... ids) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            boolean found = true;
            for (long id : ids) found &= capture.ids.contains(id);
            if (found) return;
            Thread.sleep(250L);
        }
        assertNull(capture.error.get(), () -> "MySQL stream failed: " + capture.error.get());
        for (long id : ids) assertTrue(capture.ids.contains(id), "missing committed MySQL row " + id);
    }

    private void waitForCount(Capture capture, int rows, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (capture.ids.size() < rows && capture.error.get() == null && System.nanoTime() < deadline) Thread.sleep(500L);
        assertNull(capture.error.get(), () -> "MySQL stream failed: " + capture.error.get());
    }

    private void insert(PreparedStatement statement, long id, String value) throws Exception {
        statement.setLong(1, id);
        statement.setString(2, value);
        statement.executeUpdate();
    }

    private Object currentOffset() throws Throwable {
        return functions().getTimestampToStreamOffsetFunction().timestampToStreamOffset(nodeContext(), System.currentTimeMillis());
    }

    private Connection connection() throws Exception {
        DataMap config = context.getConfig();
        return DriverManager.getConnection("jdbc:mysql://" + config.getString("host") + ":" + config.getInteger("port")
                + "/" + config.getString("database"), config.getString("user"), config.getString("password"));
    }

    private String qualified(String tableName) {
        return "`" + context.getConfig().getString("database") + "`.`" + tableName + "`";
    }

    private void execute(String sql) throws Exception {
        try (Connection connection = connection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    @Override
    protected ConnectorTestContext createContext() throws Throwable {
        MysqlConnector connector = new MysqlConnector();
        DataMap config = loadConnectionConfig();
        config.put("port", Integer.parseInt(String.valueOf(config.get("port"))));
        TapLog log = new TapLog();
        TapConnectorContext nodeContext = new TapConnectorContext(loadSpecification("mysql-spec.json"), config,
                DataMap.create().kv("enableTransaction", true), log);
        nodeContext.setStateMap(new TestStateMap());
        ConnectorFunctions functions = new ConnectorFunctions();
        TapCodecsRegistry codecRegistry = TapCodecsRegistry.create();
        connector.registerCapabilities(functions, codecRegistry);
        return ConnectorTestContext.builder().connector(connector).nodeContext(nodeContext)
                .connectorFunctions(functions).codecRegistry(codecRegistry).config(config).log(log).build();
    }

    private DataMap loadConnectionConfig() throws Exception {
        String cdcMode = System.getProperty("connector.it.cdc.mode");
        boolean highPerformance = cdcMode == null || cdcMode.isBlank()
                ? highPerformanceCdcEnabled() : resolveHighPerformanceMode(cdcMode);
        if (!DbForgeLeaseProvider.isDbForgeSelected()) {
            DataMap config = readConnectionConfig("config/mysql-connection.json");
            config.put("highPerformance", highPerformance);
            return config;
        }
        if (dbForgeConnectionConfig == null) {
            dbForgeLeaseProvider = DbForgeLeaseProvider.fromEnvironment("tapdata-mysql-connector-it");
            DbForgeLeaseProvider.Connection connection = dbForgeLeaseProvider.acquire("mysql", "dedicated", "single");
            dbForgeConnectionConfig = DataMap.create();
            dbForgeConnectionConfig.put("host", connection.required("host"));
            dbForgeConnectionConfig.put("port", connection.requiredPort());
            dbForgeConnectionConfig.put("database", connection.required("database"));
            dbForgeConnectionConfig.put("user", connection.firstRequired("user", "username"));
            dbForgeConnectionConfig.put("password", connection.required("password"));
            dbForgeConnectionConfig.put("highPerformance", highPerformance);
            System.out.printf("[IT] DBForge MySQL lease acquired: leaseId=%s, host=%s, port=%s, database=%s, user=%s%n",
                    dbForgeLeaseProvider.getLeaseId(), dbForgeConnectionConfig.getString("host"),
                    dbForgeConnectionConfig.getInteger("port"), dbForgeConnectionConfig.getString("database"),
                    dbForgeConnectionConfig.getString("user"));
        }
        DataMap config = DataMap.create();
        config.putAll(dbForgeConnectionConfig);
        return config;
    }

    private boolean resolveHighPerformanceMode(String cdcMode) {
        if ("mysql-standard".equalsIgnoreCase(cdcMode)) return false;
        if ("mysql-high-performance".equalsIgnoreCase(cdcMode)) return true;
        throw new IllegalArgumentException("Unsupported MySQL CDC test mode: " + cdcMode);
    }

    @AfterAll
    void releaseDbForgeLease() {
        if (dbForgeLeaseProvider == null) {
            return;
        }
        try {
            dbForgeLeaseProvider.release();
            System.out.println("[IT] DBForge MySQL lease released");
        } catch (Exception error) {
            System.err.println("[IT] Failed to release DBForge MySQL lease: " + error.getMessage());
        }
    }

    private static final class Capture {
        private final List<Long> ids = Collections.synchronizedList(new ArrayList<>());
        private final List<Map<String, Object>> rows = Collections.synchronizedList(new ArrayList<>());
        private final List<TapEvent> events = Collections.synchronizedList(new ArrayList<>());
        private final AtomicReference<Object> lastOffset = new AtomicReference<>();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private StreamReadConsumer consumer;
        private Thread thread;

        private void stop() {
            if (consumer != null) consumer.streamReadEnded();
            if (thread != null) thread.interrupt();
        }
    }
}
