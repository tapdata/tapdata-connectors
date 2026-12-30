package io.tapdata.connector.doris;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mysql.cj.jdbc.MysqlDataSource;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.ConnectorIT;
import io.tapdata.it.ConnectorTestContext;
import io.tapdata.it.UnderTest;
import io.tapdata.it.schema.TestDataType;
import io.tapdata.it.schema.TestFieldSpec;
import io.tapdata.it.schema.TestTableSpec;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.it.verifier.ConnectorVerifier;
import io.tapdata.it.verifier.JdbcVerifier;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

/** Run the shared target cases and the Stream Load regressions against an isolated Doris database. */
@ExtendWith(DorisConnectorIT.TargetCases.class)
@Timeout(value = 180, unit = TimeUnit.SECONDS)
public class DorisConnectorIT extends ConnectorIT {
    static final class TargetCases implements ExecutionCondition {
        private static final List<String> SHARED = Arrays.asList("should_write_insert_records",
                "should_write_update_records", "should_write_delete_records", "should_clear_table", "should_drop_table");

        @Override
        public ConditionEvaluationResult evaluateExecutionCondition(ExtensionContext ctx) {
            if (!ctx.getTestMethod().isPresent() || ctx.getRequiredTestMethod().getDeclaringClass() == DorisConnectorIT.class
                    || SHARED.contains(ctx.getRequiredTestMethod().getName())) {
                return ConditionEvaluationResult.enabled("Doris target");
            }
            return ConditionEvaluationResult.disabled("Outside the Doris target write suite");
        }
    }

    private final List<String> created = new ArrayList<>();
    private Connection sql;

    @Override
    protected ConnectorTestContext createContext() throws Throwable {
        DataMap config = readConnectionConfig("config/doris-connection.json");
        config.put("port", Integer.parseInt(config.get("port").toString()));
        config.put("__connectionType", "target");
        return newContext(config, null);
    }

    @Override
    protected void prepareContext(ConnectorTestContext session) {
        // ConnectorIT supplies a default callback. Preserve the actual capability under test.
        Consumer<Object> original = session.getNodeContext().getFlushOffsetCallback();
        super.prepareContext(session);
        session.getNodeContext().setFlushOffsetCallback(original);
    }

    private ConnectorTestContext newContext(DataMap config, Consumer<Object> callback) throws Exception {
        DorisConnector connector = new DorisConnector();
        TapLog log = new TapLog();
        TapConnectorContext node = new TapConnectorContext(loadSpecification("spec_doris.json"), config,
                DataMap.create().kv("writeFormat", "json").kv("uniqueKeyType", "Unique"), log);
        node.setStateMap(new TestStateMap());
        node.setFlushOffsetCallback(callback);
        ConnectorFunctions functions = new ConnectorFunctions();
        TapCodecsRegistry registry = TapCodecsRegistry.create();
        connector.registerCapabilities(functions, registry);
        return ConnectorTestContext.builder().connector(connector).nodeContext(node)
                .connectorFunctions(functions).codecRegistry(registry).config(config).log(log).build();
    }

    @Override
    protected TestTableSpec createTestTableSpec() {
        return TestTableSpec.builder().tableName(TestTableSpec.randomTableName("tap_doris_it_").toLowerCase(Locale.ROOT))
                .addField(TestFieldSpec.builder().name("id").dataType("BIGINT")
                        .testDataType(TestDataType.BIGINT).primaryKey(true).build())
                .addField(TestFieldSpec.builder().name("payload").dataType("VARCHAR(256)")
                        .testDataType(TestDataType.VARCHAR).build()).build();
    }

    @Override
    protected ConnectorVerifier createVerifier() {
        return new JdbcVerifier(dataSource());
    }

    private MysqlDataSource dataSource() {
        DataMap c = context.getConfig();
        MysqlDataSource ds = new MysqlDataSource();
        ds.setUrl("jdbc:mysql://" + c.getString("host") + ":" + c.get("port") + "/" + c.getString("database"));
        ds.setUser(c.getString("user"));
        ds.setPassword(c.getString("password"));
        return ds;
    }

    @Override
    protected void createTableIfNeeded() throws Exception {
        create(spec.getTableName());
    }

    @Test
    @UnderTest(value = "createTableV2", requiresVerifier = true)
    void should_round_trip_table_comment() throws Throwable {
        String special = " 订单's \"note\" \\n\\'\n\t\r\b\0\032 ; -- /* */ %_ ";
        checkTableComments(false, special, "尾部反斜杠\\");
        checkTableComments(true, special, "尾部反斜杠\\");
    }

    @Test
    @UnderTest(value = "createTableV2", requiresVerifier = true)
    void should_preserve_empty_table_comments() throws Throwable {
        checkTableComments(false, null, "", "   ", "  订单表  ", "OLAP");
    }

    private void checkTableComments(boolean noBackslashEscapes, String... comments) throws Throwable {
        DataMap config = DataMap.create();
        config.putAll(context.getConfig());
        if (noBackslashEscapes) {
            config.put("extParams", "&sessionVariables=sql_mode='NO_BACKSLASH_ESCAPES'");
        }
        ConnectorTestContext session = newContext(config, null);
        prepareContext(session);
        TapConnectorContext node = session.getNodeContext();
        LinkedHashMap<String, String> replicas = new LinkedHashMap<>();
        replicas.put("propKey", "replication_num");
        replicas.put("propValue", "1");
        node.getNodeConfig().put("tableProperties", Collections.singletonList(replicas));
        if (sql == null) sql = dataSource().getConnection();
        Map<String, String> expected = new LinkedHashMap<>();
        session.getConnector().init(node);
        try (Statement statement = sql.createStatement()) {
            // Older Doris releases expose the engine name for a table with no COMMENT.
            // Use a table created directly through JDBC as the independent control.
            String defaultComment = null;
            if (Arrays.stream(comments).anyMatch(value -> value == null || value.isEmpty())) {
                String control = spec.getTableName() + "_no_comment";
                create(control);
                defaultComment = readTableComment(statement, control);
            }
            for (String comment : comments) {
                String name = spec.getTableName() + "_comment_" + created.size();
                TapTable table = schema(name);
                table.setComment(comment);
                assertFalse(session.getConnectorFunctions().getCreateTableV2Function()
                        .createTable(node, new TapCreateTableEvent().table(table)).getTableExists());
                created.add(name);
                expected.put(name, comment == null || comment.isEmpty() ? defaultComment : comment);
                assertEquals(expected.get(name), readTableComment(statement, name), name);
            }
            Map<String, String> actual = new HashMap<>();
            session.getConnector().discoverSchema(node, new ArrayList<>(expected.keySet()), expected.size(),
                    tables -> tables.forEach(table -> actual.put(table.getId(), table.getComment())));
            assertEquals(expected, actual);
        } finally {
            session.getConnector().stop(node);
        }
    }

    private static String readTableComment(Statement statement, String name) throws Exception {
        try (ResultSet rows = statement.executeQuery("SELECT TABLE_COMMENT FROM information_schema.tables "
                + "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '" + name + "'")) {
            assertTrue(rows.next(), name);
            return rows.getString(1);
        }
    }

    private TapTable create(String name) throws Exception {
        if (sql == null) sql = dataSource().getConnection();
        try (Statement s = sql.createStatement()) {
            s.execute("CREATE TABLE " + name + " (id BIGINT NOT NULL, payload VARCHAR(256) NULL) "
                    + "UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                    + "PROPERTIES ('replication_num'='1','enable_unique_key_merge_on_write'='true')");
            created.add(name);
        }
        TapTable table = schema(name);
        registerTable(table);
        return table;
    }

    @Override
    protected void dropResidualTables() {
        // This suite owns only the exact names created by this test, never a shared prefix.
    }

    @AfterEach
    void removeTables() throws Exception {
        if (sql == null) return;
        try (Connection conn = sql; Statement s = conn.createStatement()) {
            for (String name : created) s.execute("DROP TABLE IF EXISTS " + name + " FORCE");
        }
    }

    private static TapTable schema(String name) {
        return new TapTable(name, name).add(new TapField("id", "bigint").primaryKeyPos(1))
                .add(new TapField("payload", "varchar(256)"));
    }

    private static TapTable partialSchema(String name) {
        return new TapTable(name, name).add(new TapField("id", "bigint").primaryKeyPos(1))
                .add(new TapField("c1", "string")).add(new TapField("c2", "string"))
                .add(new TapField("keep_v", "string"));
    }

    private TapTable seeded(String suffix) throws Exception {
        return seeded(suffix, false, false);
    }

    private TapTable seeded(String suffix, boolean varchar, boolean disableCompaction) throws Exception {
        String name = spec.getTableName() + "_" + suffix;
        if (sql == null) sql = dataSource().getConnection();
        try (Statement s = sql.createStatement()) {
            String keyType = varchar ? "VARCHAR(48)" : "BIGINT";
            s.execute("CREATE TABLE " + name + " (id " + keyType + " NOT NULL, "
                    + "c1 STRING NULL, c2 STRING NULL, keep_v STRING NULL) "
                    + "UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                    + "PROPERTIES ('replication_num'='1','enable_unique_key_merge_on_write'='true'"
                    + (disableCompaction ? ",'disable_auto_compaction'='true'" : "") + ")");
            created.add(name);
            StringJoiner rows = new StringJoiner(",");
            for (int i = 1; i <= 10; i++) rows.add("(" + i + ",'a','b','keep-" + i + "')");
            s.execute("INSERT INTO " + name + " VALUES " + rows);
        }
        TapTable table = partialSchema(name);
        if (varchar) table.getNameFieldMap().get("id").setDataType("varchar(48)");
        return table;
    }

    private static TapRecordEvent update(long id, String column, String value) {
        return keyedUpdate(id, column, value);
    }

    private static TapRecordEvent keyedUpdate(Object id, String column, String value) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", id);
        after.put(column, value);
        return new TapUpdateRecordEvent().init().before(Collections.singletonMap("id", id)).after(after);
    }

    private static List<TapRecordEvent> alternating() {
        List<TapRecordEvent> updates = new ArrayList<>();
        for (int i = 1; i <= 10; i++) updates.add(update(i, i % 2 == 1 ? "c1" : "c2", "new-" + i));
        return updates;
    }

    private void assertValues(TapTable table, boolean secondGroup) throws Exception {
        try (Statement s = sql.createStatement();
             ResultSet rs = s.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId() + " ORDER BY id")) {
            for (int i = 1; i <= 10; i++) {
                assertTrue(rs.next());
                assertEquals(i, rs.getLong(1));
                assertEquals(i % 2 == 1 ? "new-" + i : "a", rs.getString(2));
                assertEquals(secondGroup && i % 2 == 0 ? "new-" + i : "b", rs.getString(3));
                assertEquals("keep-" + i, rs.getString(4));
            }
            assertFalse(rs.next());
        }
    }

    private final class Target implements AutoCloseable {
        private final ConnectorTestContext session;
        private final AtomicInteger results = new AtomicInteger();

        Target(StreamLoadGate gate) throws Throwable {
            this(context.getConfig(), gate.address());
        }

        Target(DataMap connection, String address) throws Throwable {
            this(connection, address, null);
        }

        Target(DataMap connection, String address, Consumer<Object> callback) throws Throwable {
            this(connection, address, callback, null);
        }

        Target(DataMap connection, String address, Consumer<Object> callback, String cacheMode) throws Throwable {
            this(connection, address, callback, cacheMode, 0);
        }

        Target(DataMap connection, String address, Consumer<Object> callback, String cacheMode, int minuteLimit) throws Throwable {
            this(connection, address, callback, cacheMode, minuteLimit, false);
        }

        Target(DataMap connection, String address, Consumer<Object> callback, String cacheMode, int minuteLimit,
               boolean keepLast) throws Throwable {
            DataMap config = DataMap.create();
            config.putAll(connection);
            config.put("dorisHttp", address);
            session = newContext(config, callback);
            prepareContext(session);
            session.getNodeContext().getNodeConfig().put("flushTimeoutSeconds", 3);
            session.getNodeContext().getNodeConfig().put("flushSizeMB", 1);
            session.getNodeContext().getNodeConfig().put("minuteLimitMB", minuteLimit);
            if (keepLast) session.getNodeContext().getNodeConfig().put("keepLastSameColumnUpdate", true);
            if (cacheMode != null) session.getNodeContext().getNodeConfig().put("asyncCacheMode", cacheMode);
            session.getConnector().init(session.getNodeContext());
        }

        void control(long position) throws Throwable {
            HeartbeatEvent event = new HeartbeatEvent().init().referenceTime(position);
            tag(event, position);
            session.getConnectorFunctions().getProcessControlFunction().processControl(session.getNodeContext(), event);
        }

        void write(TapTable table, List<TapRecordEvent> events) throws Throwable {
            for (TapRecordEvent event : events) event.setTableId(table.getId());
            AtomicInteger notifications = new AtomicInteger();
            session.getConnectorFunctions().getWriteRecordFunction().writeRecord(session.getNodeContext(),
                    events, table, result -> {
                        notifications.incrementAndGet();
                        results.incrementAndGet();
                        long inserts = events.stream().filter(TapInsertRecordEvent.class::isInstance).count();
                        assertEquals(inserts, result.getInsertedCount());
                        long deletes = events.stream().filter(TapDeleteRecordEvent.class::isInstance).count();
                        assertEquals(deletes, result.getRemovedCount());
                        assertEquals(events.size() - inserts - deletes, result.getModifiedCount());
                    });
            assertEquals(1, notifications.get());
        }

        @Override
        public void close() throws Exception {
            try {
                session.getConnector().stop(session.getNodeContext());
            } catch (Throwable error) {
                throw new IllegalStateException("Doris stop failed", error);
            }
        }
    }

    private StreamLoadGate gate(TapTable blocked) throws Exception {
        return new StreamLoadGate(context.getConfig().getString("dorisHttp"),
                blocked == null ? null : blocked.getId(), 2);
    }

    private static List<TapRecordEvent> fullRow(int id, String tag) {
        TapUpdateRecordEvent event = (TapUpdateRecordEvent) update(id, "c1", tag + id);
        event.getAfter().put("c2", "b" + id);
        event.getAfter().put("keep_v", "keep-" + id);
        return Collections.singletonList(event);
    }

    private FutureTask<Void> submitWrite(Target target, TapTable table, TapRecordEvent event) {
        FutureTask<Void> write = new FutureTask<>(() -> {
            try {
                target.write(table, Collections.singletonList(event));
            } catch (Throwable error) {
                throw new AssertionError(error);
            }
            return null;
        });
        new Thread(write, "doris-it-gated-write").start();
        return write;
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_acknowledge_snapshot_only_after_doris_accepts_it() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            TapTable table = seeded("snapshot_" + mode);
            String endpoint = context.getConfig().getString("dorisHttp");
            try (StreamLoadGate gate = new StreamLoadGate(endpoint, table.getId());
                 Target target = new Target(context.getConfig(), gate.address(), offset -> {}, mode)) {
                Map<String, Object> values = new LinkedHashMap<>();
                values.put("id", 1L);
                values.put("c1", "snapshot");
                TapRecordEvent row = new TapInsertRecordEvent().init().after(values);
                row.addInfo("syncStage", "INITIAL_SYNC");
                FutureTask<Void> write = submitWrite(target, table, row);
                try {
                    assertTrue(gate.awaitBlocked());
                    assertFalse(write.isDone());
                    assertEquals(0, target.results.get());
                    assertFirstKey(table, "a", "b");
                } finally {
                    gate.release();
                }
                write.get(20, TimeUnit.SECONDS);
                assertEquals(1, target.results.get());
                assertEquals(1, gate.requests(table.getId()));
                assertFirstKey(table, "snapshot", "b");
            }
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_order_same_key_across_an_independent_upload() throws Throwable {
        TapTable table = seeded("ordered");
        String endpoint = context.getConfig().getString("dorisHttp");
        try (StreamLoadGate gate = new StreamLoadGate(endpoint, table.getId());
             Target target = new Target(gate)) {
            FutureTask<Void> first = submitWrite(target, table, update(1, "c1", "old"));
            FutureTask<Void> last;
            try {
                assertTrue(gate.awaitBlocked());
                submitWrite(target, table, update(2, "c1", "other")).get(10, TimeUnit.SECONDS);
                last = submitWrite(target, partialSchema(table.getId()), update(1, "c1", "new"));
                assertThrows(java.util.concurrent.TimeoutException.class, () -> last.get(500, TimeUnit.MILLISECONDS));
                assertEquals(2, gate.requests(table.getId()));
                assertFirstKey(table, "a", "b");
            } finally {
                gate.release();
            }
            first.get(20, TimeUnit.SECONDS);
            last.get(20, TimeUnit.SECONDS);
            assertEquals(3, target.results.get());
            assertEquals(3, gate.requests(table.getId()));
            assertFirstKey(table, "new", "b");
        }
    }

    private static void tag(TapEvent event, long position) {
        event.addInfo("syncStage", "CDC");
        event.addInfo("sourceTime", position);
        event.addInfo("streamOffset", position);
        event.addInfo("nodeIds", Collections.singletonList("source"));
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_share_minute_limit_across_tables_and_resume_in_next_minute() throws Throwable {
        TapTable a = seeded("limit_a");
        TapTable b = seeded("limit_b");
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        String payload = String.join("", Collections.nCopies(524288, "x"));
        try (StreamLoadGate gate = gate(null);
             Target target = new Target(context.getConfig(), gate.address(), offsets::add, "disk", 1)) {
            TapRecordEvent first = update(1, "c1", payload);
            TapRecordEvent second = update(1, "c1", payload);
            tag(first, 1);
            tag(second, 2);
            long startMinute = System.currentTimeMillis() / 60000;
            target.write(a, Collections.singletonList(first));
            target.write(b, Collections.singletonList(second));
            assertTrue(System.currentTimeMillis() / 60000 > startMinute);
            assertTrue(offsets.isEmpty());
            target.control(2);
            assertOffset(offsets, 2);
            assertEquals(1, gate.requests(a.getId()));
            assertEquals(1, gate.requests(b.getId()));
            assertFirstKey(a, payload, "b");
            assertFirstKey(b, payload, "b");
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_flush_only_hot_table_and_wait_for_cold_table_before_confirming() throws Throwable {
        TapTable hot = seeded("hot");
        TapTable cold = seeded("cold");
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        String payload = String.join("", Collections.nCopies(524288, "x"));
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), cold.getId());
             Target target = new Target(context.getConfig(), gate.address(), offsets::add)) {
            TapRecordEvent first = update(1, "c1", "cold");
            tag(first, 1);
            target.write(cold, Collections.singletonList(first));
            for (int id = 1; id <= 2; id++) {
                TapRecordEvent row = update(id, "c1", payload);
                tag(row, id + 1L);
                target.write(hot, Collections.singletonList(row));
            }
            target.control(3);
            try {
                long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (gate.requests(hot.getId()) == 0 && System.nanoTime() < limit) Thread.sleep(10);
                assertEquals(1, gate.requests(hot.getId()));
                assertEquals(0, gate.requests(cold.getId()));
                assertTrue(gate.awaitBlocked());
                assertTrue(offsets.isEmpty());
            } finally {
                gate.release();
            }
            assertOffset(offsets, 3);
            assertEquals(2, gate.requests(hot.getId()));
            assertEquals(1, gate.requests(cold.getId()));
            assertFirstKey(cold, "cold", "b");
            assertFirstKey(hot, payload, "b");
        }
    }

    @Test
    @Timeout(180)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_batch_490_serial_calls_and_confirm_only_after_the_last_table() throws Throwable {
        verifyBufferedBatch("memory");
    }

    @Test
    @Timeout(180)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_stream_disk_batches_and_confirm_only_after_the_last_table() throws Throwable {
        verifyBufferedBatch(null);
    }

    private void verifyBufferedBatch(String cacheMode) throws Throwable {
        List<TapTable> tables = new ArrayList<>();
        for (int i = 0; i < 49; i++) tables.add(seeded("async" + i));
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), tables.get(48).getId());
             Target target = new Target(context.getConfig(), gate.address(), offsets::add, cacheMode)) {
            long position = 0;
            for (int id = 1; id <= 10; id++) {
                for (TapTable table : tables) {
                    List<TapRecordEvent> row = fullRow(id, "async");
                    tag(row.get(0), ++position);
                    target.write(table, row);
                }
            }
            target.control(position);
            try {
                assertTrue(gate.awaitBlocked());
                assertEquals(490, target.results.get());
                assertTrue(offsets.isEmpty());
                for (TapTable table : tables) assertEquals(1, gate.requests(table.getId()));
                assertTrue(offsets.isEmpty());
            } finally {
                gate.release();
            }
            Object ack = offsets.poll(30, TimeUnit.SECONDS);
            assertTrue(ack instanceof TapCallbackOffset);
            assertEquals(490L, ((TapCallbackOffset) ack).get("streamOffset"));
            verifyFullRows(tables, "async");
            assertTrue(offsets.isEmpty());
        }
    }

    @Test
    @Timeout(60)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_wait_for_a_barrier_when_the_earlier_table_has_not_entered_write_record() throws Throwable {
        TapTable early = seeded("early");
        TapTable late = seeded("late");
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), early.getId());
             Target target = new Target(context.getConfig(), gate.address(), offsets::add)) {
            List<TapRecordEvent> last = fullRow(1, "last");
            tag(last.get(0), 200);
            target.write(late, last);
            // Simulate an unregistered earlier table. Wait for actual visibility, not a timer tick.
            try (Statement s = sql.createStatement()) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (true) {
                    try (ResultSet rs = s.executeQuery("SELECT c1 FROM " + late.getId() + " WHERE id=1")) {
                        if (rs.next() && "last1".equals(rs.getString(1))) break;
                    }
                    assertTrue(System.nanoTime() < deadline, "Later table did not flush");
                    Thread.sleep(50);
                }
            }
            assertTrue(offsets.isEmpty());
            List<TapRecordEvent> first = fullRow(1, "first");
            tag(first.get(0), 100);
            target.write(early, first);
            target.control(200);
            try {
                assertTrue(gate.awaitBlocked());
                assertTrue(offsets.isEmpty());
            } finally {
                gate.release();
            }
            Object ack = offsets.poll(20, TimeUnit.SECONDS);
            assertTrue(ack instanceof TapCallbackOffset);
            assertEquals(200L, ((TapCallbackOffset) ack).get("streamOffset"));
            assertTrue(offsets.isEmpty());
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_batch_deletes_and_reinsert_only_after_the_delete_is_visible() throws Throwable {
        checkDeleteAndReinsert(false);
        checkDeleteAndReinsert(true);
    }

    private void checkDeleteAndReinsert(boolean keepLast) throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            TapTable table = seeded("del_" + mode + keepLast, true, false);
            BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
            String endpoint = context.getConfig().getString("dorisHttp");
            try (StreamLoadGate gate = new StreamLoadGate(endpoint, table.getId(), 4).captureAttempts();
                 Target target = new Target(context.getConfig(), gate.address(), offsets::add, mode, 0, keepLast)) {
                int position = 0;
                for (int i = 1; i <= 24; i++) {
                    String key = "k-" + i;
                    for (int round = 1; round <= 2; round++) {
                        Map<String, Object> row = new LinkedHashMap<>();
                        row.put("id", key);
                        row.put("c1", "insert-" + round);
                        row.put("c2", "value-" + round);
                        List<TapRecordEvent> events = new ArrayList<>();
                        events.add(new TapInsertRecordEvent().init().after(row));
                        events.add(keyedUpdate(key, "c1", "update-" + round));
                        if (round == 1 || i % 2 == 0) {
                            events.add(new TapDeleteRecordEvent().init().before(Collections.singletonMap("id", key)));
                        }
                        for (TapRecordEvent event : events) tag(event, ++position);
                        target.write(table, events);
                    }
                }
                target.control(position);
                try {
                    assertTrue(gate.awaitBlocked());
                    assertTrue(offsets.isEmpty());
                    try (Statement st = sql.createStatement();
                         ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table.getId() + " WHERE id LIKE 'k-%'")) {
                        assertTrue(rs.next());
                        assertEquals(0, rs.getInt(1));
                    }
                } finally {
                    gate.release();
                }
                assertOffset(offsets, position);
                assertTrue(offsets.isEmpty());
                assertEquals(6, gate.requests(table.getId()));
                ObjectMapper mapper = new ObjectMapper();
                for (int i = 0; i < 6; i++) {
                    Set<String> keys = new HashSet<>();
                    for (com.fasterxml.jackson.databind.JsonNode row : mapper.readTree(gate.body(i))) {
                        assertTrue(keys.add(row.get("id").asText()));
                        assertEquals(i % 3 == 2 ? 1 : 0, row.get("__DORIS_DELETE_SIGN__").asInt());
                    }
                    for (int n = 1; n <= 24; n++) assertEquals(i != 5 || n % 2 == 0, keys.remove("k-" + n));
                    assertTrue(keys.isEmpty());
                }
                try (Statement st = sql.createStatement();
                     ResultSet rs = st.executeQuery("SELECT id,c1,c2 FROM " + table.getId() + " WHERE id LIKE 'k-%'")) {
                    Set<String> remaining = new HashSet<>();
                    while (rs.next()) {
                        assertTrue(remaining.add(rs.getString(1)));
                        assertEquals("update-2", rs.getString(2));
                        assertEquals("value-2", rs.getString(3));
                    }
                    for (int i = 1; i <= 24; i += 2) assertTrue(remaining.remove("k-" + i));
                    assertTrue(remaining.isEmpty());
                }
            }
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_schedule_repeated_inserts_in_order_before_acknowledging() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            TapTable table = seeded("repeat_" + mode, true, false);
            BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
            String endpoint = context.getConfig().getString("dorisHttp");
            try (StreamLoadGate gate = new StreamLoadGate(endpoint, table.getId(), 7).captureAttempts();
                 Target target = new Target(context.getConfig(), gate.address(), offsets::add, mode)) {
                Map<String, List<String>> expected = new LinkedHashMap<>();
                int position = 0;
                for (String key : Arrays.asList("1", "2", "3")) {
                    String pattern = key.equals("2") ? "IUIUUUU" : "IUUUU";
                    List<String> history = new ArrayList<>();
                    expected.put(key, history);
                    for (int step = 0; step < pattern.length(); step++) {
                        String value = key + "-" + step;
                        history.add(value);
                        TapRecordEvent event;
                        if (pattern.charAt(step) == 'I') {
                            Map<String, Object> row = new LinkedHashMap<>();
                            row.put("id", key);
                            row.put("c1", value);
                            row.put("c2", "from-" + value);
                            event = new TapInsertRecordEvent().init().after(row);
                        } else {
                            event = keyedUpdate(key, "c1", value);
                        }
                        tag(event, ++position);
                        target.write(table, Collections.singletonList(event));
                    }
                }
                target.control(position);
                try {
                    assertTrue(gate.awaitBlocked());
                    assertTrue(offsets.isEmpty());
                } finally {
                    gate.release();
                }
                assertOffset(offsets, position);
                assertTrue(offsets.isEmpty());
                assertEquals(7, gate.requests(table.getId()));
                ObjectMapper mapper = new ObjectMapper();
                Map<String, List<String>> actual = new LinkedHashMap<>();
                for (int i = 0; i < 7; i++) {
                    Set<String> seen = new HashSet<>();
                    for (com.fasterxml.jackson.databind.JsonNode row : mapper.readTree(gate.body(i))) {
                        String key = row.get("id").asText();
                        assertTrue(seen.add(key));
                        actual.computeIfAbsent(key, ignored -> new ArrayList<>()).add(row.get("c1").asText());
                    }
                }
                assertEquals(expected, actual);
                try (Statement s = sql.createStatement();
                     ResultSet rs = s.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId()
                             + " WHERE id IN ('1','2','3') ORDER BY id")) {
                    for (String key : expected.keySet()) {
                        assertTrue(rs.next());
                        assertEquals(key, rs.getString(1));
                        assertEquals(key + (key.equals("2") ? "-6" : "-4"), rs.getString(2));
                        assertEquals("from-" + key + (key.equals("2") ? "-2" : "-0"), rs.getString(3));
                        assertEquals("keep-" + key, rs.getString(4));
                    }
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_keep_last_same_column_update_only_when_enabled() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            checkSameColumnUpdates(mode, 1, false);
            for (int keys : new int[]{1, 10, 101}) checkSameColumnUpdates(mode, keys, true);
        }
    }

    private void checkSameColumnUpdates(String mode, int keys, boolean keepLast) throws Throwable {
        TapTable table = seeded("same_" + mode + keys + keepLast);
        if (keys > 10) {
            StringJoiner rows = new StringJoiner(",");
            for (int i = 11; i <= keys; i++) rows.add("(" + i + ",'a','b','keep-" + i + "')");
            try (Statement s = sql.createStatement()) {
                s.execute("INSERT INTO " + table.getId() + " VALUES " + rows);
            }
        }
        int count = keepLast ? 1000 : 3;
        List<TapRecordEvent> events = new ArrayList<>();
        Map<Integer, String> expected = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            int id = keys == 101 ? (i % 10 == 9 ? 2 + i / 10 : 1) : 1 + i % keys;
            String value = i == count - 1 ? null : "v-" + i;
            expected.put(id, value);
            TapRecordEvent event = update(id, "c1", value);
            tag(event, i + 1);
            events.add(event);
        }
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        String endpoint = context.getConfig().getString("dorisHttp");
        try (StreamLoadGate gate = new StreamLoadGate(endpoint, table.getId(), 1).captureAttempts();
             Target target = new Target(context.getConfig(), gate.address(), offsets::add, mode, 0, keepLast)) {
            target.write(table, events.subList(0, count / 2));
            target.write(table, events.subList(count / 2, count));
            target.control(count);
            try {
                assertTrue(gate.awaitBlocked());
                assertTrue(offsets.isEmpty());
            } finally {
                gate.release();
            }
            assertOffset(offsets, count);
            assertEquals(keepLast ? 1 : count, gate.requests(table.getId()));
            ObjectMapper mapper = new ObjectMapper();
            assertEquals(keys, mapper.readTree(gate.body(0)).size());
            if (!keepLast) {
                assertEquals("v-0", mapper.readTree(gate.body(0)).get(0).get("c1").asText());
                assertEquals("v-1", mapper.readTree(gate.body(1)).get(0).get("c1").asText());
            }
            try (Statement s = sql.createStatement();
                 ResultSet rs = s.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId() + " ORDER BY id")) {
                for (int id = 1; id <= Math.max(10, keys); id++) {
                    assertTrue(rs.next());
                    assertEquals(id, rs.getInt(1));
                    assertEquals(expected.getOrDefault(id, "a"), rs.getString(2));
                    assertEquals("b", rs.getString(3));
                    assertEquals("keep-" + id, rs.getString(4));
                }
                assertFalse(rs.next());
            }
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_plan_hot_keys_preserving_nulls_omissions_and_offsets() throws Throwable {
        checkHotKeys(false);
        checkHotKeys(true);
    }

    private void checkHotKeys(boolean keepLast) throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            TapTable table = seeded("hot_" + mode + keepLast, true, false);
            BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
            try (StreamLoadGate gate = gate(null);
                 Target target = new Target(context.getConfig(), gate.address(), offsets::add, mode, 0, keepLast)) {
                int position = 0;
                for (int i = 1; i <= 10; i++) {
                    String id = String.valueOf(i);
                    List<TapRecordEvent> events = new ArrayList<>();
                    events.add(keyedUpdate(id, "c1", "first-" + i));
                    events.add(keyedUpdate(id, "c2", "before"));
                    events.add(keyedUpdate(id, "c2", i % 2 == 0 ? null : "last-" + i));
                    for (TapRecordEvent event : events) tag(event, ++position);
                    target.write(table, events);
                }
                target.control(position);
                assertOffset(offsets, position);
                assertTrue(offsets.isEmpty());
                assertEquals(3, gate.requests(table.getId()));
                try (Statement s = sql.createStatement();
                     ResultSet rs = s.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId()
                             + " ORDER BY CAST(id AS BIGINT)")) {
                    for (int i = 1; i <= 10; i++) {
                        assertTrue(rs.next());
                        assertEquals(i, rs.getInt(1));
                        assertEquals("first-" + i, rs.getString(2));
                        assertEquals(i % 2 == 0 ? null : "last-" + i, rs.getString(3));
                        assertEquals("keep-" + i, rs.getString(4));
                    }
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_merge_independent_varchar_keys_and_preserve_conflicts() throws Throwable {
        for (String mode : Arrays.asList("memory", "disk")) {
            TapTable table = seeded("varchar_" + mode, true, false);
            BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
            try (StreamLoadGate gate = gate(null);
                 Target target = new Target(context.getConfig(), gate.address(), offsets::add, mode)) {
                for (int i = 1; i <= 6; i++) {
                    TapRecordEvent row = keyedUpdate(String.valueOf(i), i % 2 == 1 ? "c1" : "c2", "v" + i);
                    tag(row, i);
                    target.write(table, Collections.singletonList(row));
                }
                target.control(6);
                assertOffset(offsets, 6);
                assertEquals(2, gate.requests(table.getId()));
                try (Statement s = sql.createStatement();
                     ResultSet rs = s.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId()
                             + " ORDER BY CAST(id AS BIGINT)")) {
                    for (int i = 1; i <= 10; i++) {
                        assertTrue(rs.next());
                        assertEquals(i, rs.getInt(1));
                        assertEquals(i <= 6 && i % 2 == 1 ? "v" + i : "a", rs.getString(2));
                        assertEquals(i <= 6 && i % 2 == 0 ? "v" + i : "b", rs.getString(3));
                        assertEquals("keep-" + i, rs.getString(4));
                    }
                    assertFalse(rs.next());
                }
                writeOrdered(target, table, "1");
                assertOffset(offsets, 9);
                assertEquals(5, gate.requests(table.getId()));
                assertFirstKey(table, "last", "middle");
            }
        }
    }

    private static void assertOffset(BlockingQueue<Object> offsets, long expected) throws InterruptedException {
        Object ack = offsets.poll(20, TimeUnit.SECONDS);
        assertTrue(ack instanceof TapCallbackOffset);
        assertEquals(expected, ((TapCallbackOffset) ack).get("streamOffset"));
        assertTrue(offsets.isEmpty());
    }

    private void writeOrdered(Target target, TapTable table, Object key) throws Throwable {
        List<TapRecordEvent> rows = Arrays.asList(keyedUpdate(key, "c1", "first"),
                keyedUpdate(key, "c2", "middle"), keyedUpdate(key, "c1", "last"));
        for (int i = 0; i < rows.size(); i++) tag(rows.get(i), 7L + i);
        target.write(table, rows);
        target.control(9);
    }

    private void assertFirstKey(TapTable table, String c1, String c2) throws Exception {
        try (Statement s = sql.createStatement();
             ResultSet rs = s.executeQuery("SELECT c1,c2,keep_v FROM " + table.getId() + " WHERE id='1'")) {
            assertTrue(rs.next());
            assertEquals(c1, rs.getString(1));
            assertEquals(c2, rs.getString(2));
            assertEquals("keep-1", rs.getString(3));
            assertFalse(rs.next());
        }
    }

    // Only a disposable single-BE instance with max_tablet_version_num=6. Never change BE settings here.
    private TapTable nearVersionLimit(String suffix) throws Exception {
        assertEquals("127.0.0.1", context.getConfig().getString("host"));
        assertTrue(context.getConfig().getString("dorisHttp").matches("127[.]0[.]0[.]1:[0-9]+"));
        TapTable table = seeded(suffix, false, true);
        try (Statement s = sql.createStatement()) {
            for (int i = 0; i < 4; i++) {
                s.execute("INSERT INTO " + table.getId() + " VALUES (10,'a','b','keep-10')");
            }
        }
        return table;
    }

    private void compact(TapTable table) throws Exception {
        long tablet;
        try (Statement s = sql.createStatement(); ResultSet rs = s.executeQuery("SHOW TABLETS FROM " + table.getId())) {
            assertTrue(rs.next());
            tablet = rs.getLong("TabletId");
            assertFalse(rs.next());
        }
        java.net.HttpURLConnection request = (java.net.HttpURLConnection) new java.net.URL("http://"
                + context.getConfig().getString("dorisHttp") + "/api/compaction/run?tablet_id=" + tablet
                + "&compact_type=cumulative").openConnection();
        request.setInstanceFollowRedirects(false);
        request.setConnectTimeout(3000);
        request.setReadTimeout(5000);
        request.setRequestMethod("POST");
        try (java.io.InputStream in = request.getInputStream()) {
            assertEquals("Success", new ObjectMapper().readTree(in).path("status").asText());
        } finally {
            request.disconnect();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "DORIS_IT_E235", matches = "true")
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_report_version_limit_once_and_allow_replay_from_last_checkpoint() throws Throwable {
        TapTable table = nearVersionLimit("replay");
        try (StreamLoadGate gate = gate(null); Target target = new Target(gate)) {
            DorisTabletVersionLimitException failure = assertThrows(DorisTabletVersionLimitException.class,
                    () -> writeOrdered(target, table, 1L));
            assertTrue(failure.getMessage().contains("[E-235]"), failure.toString());
            assertTrue(failure.getMessage().contains("version count"));
            assertEquals(2, gate.requests(table.getId()));
            assertEquals(0, target.results.get());
            assertFirstKey(table, "first", "b");
            compact(table);
            writeOrdered(target, table, 1L);
            assertEquals(1, target.results.get());
            assertFirstKey(table, "last", "middle");
            assertEquals(5, gate.requests(table.getId()));
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "DORIS_IT_E235", matches = "true")
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_resume_failed_timer_request_after_version_limit() throws Throwable {
        TapTable table = nearVersionLimit("timer");
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"),
                table.getId(), 3).captureAttempts();
             Target target = new Target(context.getConfig(), gate.address(), offsets::add)) {
            writeOrdered(target, table, 1L);
            target.control(9);
            try {
                assertTrue(gate.awaitBlocked());
                assertTrue(offsets.isEmpty());
                assertArrayEquals(gate.body(1), gate.body(2));
                assertFirstKey(table, "first", "b");
                compact(table);
            } finally {
                gate.release();
            }
            assertOffset(offsets, 9);
            assertFirstKey(table, "last", "middle");
        }
    }

    private void verifyFullRows(List<TapTable> tables, String tag) throws Exception {
        try (Statement s = sql.createStatement()) {
            for (TapTable table : tables) {
                try (ResultSet rs = s.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId() + " ORDER BY id")) {
                    for (int id = 1; id <= 10; id++) {
                        assertTrue(rs.next());
                        assertEquals(id, rs.getLong(1));
                        assertEquals(tag + id, rs.getString(2));
                        assertEquals("b" + id, rs.getString(3));
                        assertEquals("keep-" + id, rs.getString(4));
                    }
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_measure_serial_and_overlapping_full_rows_on_49_tables() throws Throwable {
        List<TapTable> tables = new ArrayList<>();
        for (int i = 0; i < 49; i++) tables.add(seeded("full" + i));
        ExecutorService pool = Executors.newFixedThreadPool(10);
        try (StreamLoadGate gate = gate(null); Target target = new Target(gate)) {
            long start = System.nanoTime();
            for (int id = 1; id <= 10; id++) {
                for (TapTable table : tables) target.write(table, fullRow(id, "serial"));
            }
            long serialMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            for (TapTable table : tables) assertEquals(10, gate.requests(table.getId()));
            assertEquals(490, target.results.get());
            verifyFullRows(tables, "serial");
            long controlMs = parallelRound(pool, target, tables, false);
            for (TapTable table : tables) assertEquals(20, gate.requests(table.getId()));
            assertEquals(980, target.results.get());
            verifyFullRows(tables, "control");
            long concurrentMs = parallelRound(pool, target, tables, true);
            int loads = tables.stream().mapToInt(table -> gate.requests(table.getId())).sum() - 980;
            System.out.printf("Doris full rows: serial=490 PUT/%d ms, control=490 PUT/%d ms, overlapping=%d PUT/%d ms%n",
                    serialMs, controlMs, loads, concurrentMs);
            assertTrue(loads >= 49 && loads < 490);
            assertEquals(1470, target.results.get());
            verifyFullRows(tables, "parallel");
            // The key partitioner can send ids 1..10 to ten different workers.
            // Each worker now advances independently, without a barrier per table.
            long freeControl = independentWorkers(pool, target, tables, false);
            int before = tables.stream().mapToInt(table -> gate.requests(table.getId())).sum();
            assertEquals(1470 + loads, before);
            verifyFullRows(tables, "control");
            long freeMerged = independentWorkers(pool, target, tables, true);
            int actual = tables.stream().mapToInt(table -> gate.requests(table.getId())).sum() - before;
            System.out.printf("Doris independent workers: control=490 PUT/%d ms, shared=%d PUT/%d ms%n",
                    freeControl, actual, freeMerged);
            assertTrue(actual >= 49 && actual <= 490);
            assertEquals(2450, target.results.get());
            verifyFullRows(tables, "parallel");
        } finally {
            pool.shutdownNow();
        }
    }

    private long independentWorkers(ExecutorService pool, Target target, List<TapTable> tables, boolean shared) throws Throwable {
        long start = System.nanoTime();
        for (Future<Throwable> write : writeKeys(pool, target, tables, shared)) {
            Throwable failure = write.get(60, TimeUnit.SECONDS);
            if (failure != null) throw failure;
        }
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private long parallelRound(ExecutorService pool, Target target, List<TapTable> tables, boolean shared) throws Throwable {
        long start = System.nanoTime();
        for (TapTable table : tables) {
            for (Future<Throwable> write : overlapping(pool, target, table, shared)) {
                Throwable failure = write.get(30, TimeUnit.SECONDS);
                if (failure != null) throw failure;
            }
        }
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private List<Future<Throwable>> overlapping(ExecutorService pool, Target target, TapTable table, boolean shared) {
        return writeKeys(pool, target, Collections.singletonList(table), shared);
    }

    private List<Future<Throwable>> writeKeys(ExecutorService pool, Target target, List<TapTable> tables, boolean shared) {
        CyclicBarrier ready = new CyclicBarrier(10);
        List<Future<Throwable>> writes = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            int id = i;
            // A separate metadata instance per call is the no-merge control. Keep
            // the physical table, columns, worker pool and connection settings identical.
            List<TapTable> schemas = new ArrayList<>();
            for (TapTable table : tables) schemas.add(shared ? table : partialSchema(table.getId()));
            writes.add(pool.submit(() -> {
                try {
                    ((DorisConnector) target.session.getConnector()).getDorisStreamLoader();
                    ready.await(10, TimeUnit.SECONDS);
                    for (TapTable schema : schemas) target.write(schema, fullRow(id, shared ? "parallel" : "control"));
                    return null;
                } catch (Throwable error) {
                    return error;
                }
            }));
        }
        return writes;
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_reject_every_waiter_when_overlapping_loads_fail() throws Throwable {
        TapTable table = seeded("rejected");
        ExecutorService pool = Executors.newFixedThreadPool(10);
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), table.getId(), 0);
             Target target = new Target(gate)) {
            List<Future<Throwable>> writes = overlapping(pool, target, table, true);
            try {
                assertTrue(gate.awaitMerged());
                assertEquals(0, target.results.get());
                try (Statement s = sql.createStatement()) {
                    s.execute("DROP TABLE " + table.getId());
                    created.remove(table.getId());
                }
            } finally {
                gate.release();
            }
            for (Future<Throwable> write : writes) assertTrue(write.get(30, TimeUnit.SECONDS) instanceof Exception);
            assertEquals(0, target.results.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_stop_overlapping_writers_without_confirming_and_replay() throws Throwable {
        TapTable table = seeded("waiting");
        ExecutorService pool = Executors.newFixedThreadPool(10);
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), table.getId(), 0)) {
            Target target = new Target(gate);
            List<Future<Throwable>> writes;
            try (Target stopping = target) {
                writes = overlapping(pool, stopping, table, true);
                assertTrue(gate.awaitMerged());
                assertEquals(0, stopping.results.get());
            } finally {
                gate.release();
            }
            for (Future<Throwable> write : writes) assertTrue(write.get(30, TimeUnit.SECONDS) instanceof Exception);
            assertEquals(0, target.results.get());
            try (Target recovered = new Target(gate)) {
                parallelRound(pool, recovered, Collections.singletonList(table), true);
                assertEquals(10, recovered.results.get());
                verifyFullRows(Collections.singletonList(table), "parallel");
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_group_partial_updates_within_each_of_49_calls() throws Throwable {
        try (StreamLoadGate gate = gate(null); Target target = new Target(gate)) {
            for (int i = 0; i < 49; i++) {
                TapTable table = seeded("mix" + i);
                target.write(table, alternating());
                assertEquals(2, gate.requests(table.getId()));
                assertValues(table, true);
            }
            assertEquals(49, target.results.get());
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_keep_call_boundaries_and_repeated_key_order() throws Throwable {
        TapTable table = seeded("order");
        try (StreamLoadGate gate = gate(null); Target target = new Target(gate)) {
            target.write(table, Arrays.asList(update(1, "c1", "old"), update(1, "c2", "v2"), update(1, "c1", "latest")));
            assertEquals(3, gate.requests(table.getId()));
            try (Statement s = sql.createStatement();
                 ResultSet rs = s.executeQuery("SELECT c1,c2,keep_v FROM " + table.getId() + " WHERE id=1")) {
                assertTrue(rs.next());
                assertEquals("latest", rs.getString(1));
                assertEquals("v2", rs.getString(2));
                assertEquals("keep-1", rs.getString(3));
            }
            for (TapRecordEvent e : alternating()) target.write(table, Collections.singletonList(e));
            assertEquals(13, gate.requests(table.getId()));
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_fail_without_success_when_doris_rejects_second_group() throws Throwable {
        TapTable table = seeded("reject");
        try (StreamLoadGate gate = gate(table); Target target = new Target(gate)) {
            FutureTask<Throwable> write = blockSecondGroup(table, gate, target);
            try (Statement s = sql.createStatement()) {
                s.execute("DROP TABLE " + table.getId() + " FORCE");
            } finally {
                gate.release();
            }
            assertFailed(write, target);
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_replay_after_stopping_during_second_group() throws Throwable {
        TapTable table = seeded("stop");
        try (StreamLoadGate gate = gate(table)) {
            Target target = new Target(gate);
            FutureTask<Throwable> write;
            try (Target stopping = target) {
                write = blockSecondGroup(table, gate, stopping);
            }
            assertFailed(write, target);
        }
        replay(table);
    }

    private FutureTask<Throwable> blockSecondGroup(TapTable table, StreamLoadGate gate, Target target) throws Exception {
        FutureTask<Throwable> write = new FutureTask<>(() -> {
            try {
                target.write(table, alternating());
                return null;
            } catch (Throwable failed) {
                return failed;
            }
        });
        new Thread(write, "doris-it-writer").start();
        assertTrue(gate.awaitBlocked());
        assertFalse(write.isDone());
        assertEquals(0, target.results.get());
        assertValues(table, false);
        return write;
    }

    private void assertFailed(FutureTask<Throwable> write, Target target) throws Exception {
        Throwable failure = write.get(30, TimeUnit.SECONDS);
        assertTrue(failure instanceof Exception, () -> "Expected an unsuccessful PUT, got " + failure);
        assertEquals(0, target.results.get());
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_write_one_oversize_row_without_blocking_or_losing_the_tail() throws Throwable {
        TapTable table = seeded("large");
        DataMap config = DataMap.create();
        config.putAll(context.getConfig());
        config.put("writeByteBufferCapacity", 1); // KiB
        char[] large = new char[12000];
        Arrays.fill(large, 'z');
        String payload = new String(large);
        try (StreamLoadGate gate = gate(null); Target target = new Target(config, gate.address())) {
            target.write(table, Arrays.asList(update(1, "c1", "first"), update(2, "c1", payload),
                    update(3, "c1", "last")));
            assertEquals(3, gate.requests(table.getId()));
            try (Statement s = sql.createStatement();
                 ResultSet rs = s.executeQuery("SELECT c1 FROM " + table.getId() + " WHERE id <= 3 ORDER BY id")) {
                for (String value : Arrays.asList("first", payload, "last")) {
                    assertTrue(rs.next());
                    assertEquals(value, rs.getString(1));
                }
                assertFalse(rs.next());
            }
        }
    }

    public static final class CrashWriter {
        public static void main(String[] args) throws Throwable {
            DataMap config = new ObjectMapper().readValue(System.in, DataMap.class);
            DorisConnectorIT fixture = new DorisConnectorIT();
            String mode = args.length == 4 ? args[3] : "ordered";
            if ("async".equals(mode) || mode.startsWith("delete-")) {
                BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
                String cache = "async".equals(mode) ? null : mode.substring("delete-".length());
                try (Target target = fixture.new Target(config, args[1], offsets::add, cache)) {
                    if (cache == null) writeTaggedRows(target, partialSchema(args[2]));
                    else writeDeleteWindow(target, partialSchema(args[2]));
                    if (offsets.poll(45, TimeUnit.SECONDS) == null) throw new AssertionError("No offset");
                    Files.createFile(Paths.get(args[0], "completed"));
                }
                return;
            }
            Target target = fixture.new Target(config, args[1]);
            if (args.length == 4) {
                ExecutorService pool = Executors.newFixedThreadPool(10);
                try {
                    fixture.parallelRound(pool, target, Collections.singletonList(partialSchema(args[2])), true);
                } finally {
                    pool.shutdownNow();
                }
            } else {
                target.write(partialSchema(args[2]), alternating());
            }
            Files.createFile(Paths.get(args[0], "completed"));
        }
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_replay_after_writer_jvm_is_killed(@TempDir Path work) throws Throwable {
        TapTable table = seeded("crash");
        try (StreamLoadGate gate = gate(table)) {
            killWriter(work, table, gate, "ordered");
        }
        replay(table);
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_replay_after_killing_a_merged_put(@TempDir Path work) throws Throwable {
        TapTable table = seeded("mergedcrash");
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), table.getId(), 0)) {
            killWriter(work, table, gate, "overlap");
        }
        try (StreamLoadGate retry = gate(null); Target fresh = new Target(retry)) {
            for (int id = 1; id <= 10; id++) fresh.write(table, fullRow(id, "parallel"));
            verifyFullRows(Collections.singletonList(table), "parallel");
            assertEquals(10, fresh.results.get());
        }
    }

    private static void writeTaggedRows(Target target, TapTable table) throws Throwable {
        for (int id = 1; id <= 10; id++) {
            List<TapRecordEvent> row = fullRow(id, "recovered");
            tag(row.get(0), id);
            target.write(table, row);
        }
        target.control(10);
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_replay_unconfirmed_buffer_after_process_exit(@TempDir Path work) throws Throwable {
        TapTable table = seeded("async_crash");
        try (StreamLoadGate gate = new StreamLoadGate(context.getConfig().getString("dorisHttp"), table.getId(), 0)) {
            killWriter(work, table, gate, "async");
            try (java.util.stream.Stream<Path> files = Files.list(work.resolve("tapdata-doris"))) {
                assertFalse(files.findAny().isPresent(), "Disk cache left after writer exit");
            }
        }
        BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
        try (StreamLoadGate retry = gate(null);
             Target fresh = new Target(context.getConfig(), retry.address(), offsets::add)) {
            writeTaggedRows(fresh, table);
            Object ack = offsets.poll(20, TimeUnit.SECONDS);
            assertTrue(ack instanceof TapCallbackOffset);
            assertEquals(10L, ((TapCallbackOffset) ack).get("streamOffset"));
            assertEquals(1, retry.requests(table.getId()));
            verifyFullRows(Collections.singletonList(table), "recovered");
        }
    }

    private static void writeDeleteWindow(Target target, TapTable table) throws Throwable {
        for (long id = 1; id <= 10; id++) {
            Map<String, Object> before = new LinkedHashMap<>();
            before.put("id", id);
            before.put("c1", "a");
            before.put("c2", "b");
            before.put("keep_v", "keep-" + id);
            Map<String, Object> after = new LinkedHashMap<>(before);
            after.put("c1", "reinsert-" + id);
            after.put("keep_v", null);
            TapRecordEvent delete = new TapDeleteRecordEvent().init().before(before);
            TapRecordEvent insert = new TapInsertRecordEvent().init().after(after);
            tag(delete, 2 * id - 1);
            tag(insert, 2 * id);
            target.write(table, Arrays.asList(delete, insert));
        }
        target.control(20);
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    void should_replay_unconfirmed_deletes_after_stopping_before_reinsert(@TempDir Path work) throws Throwable {
        for (String cache : Arrays.asList("disk", "memory")) {
            TapTable table = seeded("replay_delete_" + cache);
            try (StreamLoadGate first = gate(table).captureAttempts()) {
                killWriter(Files.createDirectory(work.resolve(cache)), table, first, "delete-" + cache);
                assertDeleteBoundary(table, first);
            }
            BlockingQueue<Object> offsets = new LinkedBlockingQueue<>();
            try (StreamLoadGate retry = gate(table).captureAttempts();
                 Target fresh = new Target(context.getConfig(), retry.address(), offsets::add, cache)) {
                writeDeleteWindow(fresh, table);
                try {
                    assertTrue(retry.awaitBlocked(), "Replay did not reach the reinsert");
                    assertDeleteBoundary(table, retry);
                    assertTrue(offsets.isEmpty(), "The reinsert is still blocked");
                } finally {
                    retry.release();
                }
                assertOffset(offsets, 20);
                assertEquals(2, retry.requests(table.getId()));
            }
            assertTrue(offsets.isEmpty());
            try (Statement st = sql.createStatement();
                 ResultSet rs = st.executeQuery("SELECT id,c1,c2,keep_v FROM " + table.getId() + " ORDER BY id")) {
                for (int id = 1; id <= 10; id++) {
                    assertTrue(rs.next());
                    assertEquals(id, rs.getLong(1));
                    assertEquals("reinsert-" + id, rs.getString(2));
                    assertEquals("b", rs.getString(3));
                    assertNull(rs.getString(4));
                }
                assertFalse(rs.next());
            }
        }
    }

    private void assertDeleteBoundary(TapTable table, StreamLoadGate gate) throws Exception {
        assertEquals(2, gate.requests(table.getId()));
        ObjectMapper mapper = new ObjectMapper();
        for (int batch = 0; batch < 2; batch++) {
            Set<Long> keys = new HashSet<>();
            for (com.fasterxml.jackson.databind.JsonNode row : mapper.readTree(gate.body(batch))) {
                assertEquals(1 - batch, row.required("__DORIS_DELETE_SIGN__").asInt());
                assertTrue(keys.add(row.required("id").asLong()));
            }
            for (long id = 1; id <= 10; id++) assertTrue(keys.remove(id));
            assertTrue(keys.isEmpty());
        }
        try (Statement st = sql.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table.getId())) {
            assertTrue(rs.next());
            assertEquals(0, rs.getInt(1), "Deletes must be visible before reinserting");
        }
    }

    private void killWriter(Path work, TapTable table, StreamLoadGate gate, String mode) throws Exception {
        String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder = new ProcessBuilder(java, "-Djava.io.tmpdir=" + work,
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "-cp", cp, CrashWriter.class.getName(),
                work.toString(), gate.address(), table.getId());
        if (!"ordered".equals(mode)) builder.command().add(mode);
        Process child = builder.inheritIO().redirectInput(ProcessBuilder.Redirect.PIPE).start();
        try {
            new ObjectMapper().writeValue(child.getOutputStream(), context.getConfig());
            // JVM startup and connector initialization precede the first PUT. Only then
            // start the separate timeout for the merge or second request.
            assertTrue(gate.awaitFirstRequest(), () -> child.isAlive()
                    ? "Child did not send the first Stream Load"
                    : "Child exited before the first Stream Load, exit code " + child.exitValue());
            if ("overlap".equals(mode) || "async".equals(mode)) {
                assertTrue(gate.awaitMerged(), "Child did not send a merged Stream Load");
            } else {
                assertTrue(gate.awaitBlocked(), "Child did not reach the second Stream Load");
                if ("ordered".equals(mode)) assertValues(table, false);
            }
            assertTrue(child.isAlive());
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS));
        }
        assertFalse(Files.exists(work.resolve("completed")));
    }

    private void replay(TapTable table) throws Throwable {
        assertValues(table, false);
        try (StreamLoadGate retry = gate(null); Target fresh = new Target(retry)) {
            fresh.write(table, alternating());
            assertEquals(2, retry.requests(table.getId()));
            assertValues(table, true);
        }
    }
}
