package io.tapdata.connector.postgres;

import io.tapdata.connector.postgres.config.PostgresConfig;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.ConnectorTestContext;
import io.tapdata.it.dbforge.DbForgeLeaseProvider;
import io.tapdata.it.performance.PerformanceAdapter;
import io.tapdata.it.schema.TestDataType;
import io.tapdata.it.schema.TestFieldSpec;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.it.schema.TestTableSpec;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.it.tpcc.TpccAdapter;
import io.tapdata.it.tpcc.TpccConnectorIT;
import io.tapdata.it.verifier.ConnectorVerifier;
import io.tapdata.it.verifier.JdbcVerifier;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.SortOn;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.DisplayName;
import java.util.UUID;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class PostgresConnectorIT extends TpccConnectorIT {

    @Test
    void physicalReaderNeverPassesMissingRows() throws Throwable {
        PostgresConnector connector = (PostgresConnector) context.getConnector();
        org.junit.jupiter.api.Assumptions.assumeTrue("physical".equals(connector.postgresConfig.getLogPluginName()));
        String name = "wal_" + randomSuffix().toLowerCase(java.util.Locale.ROOT);
        String table = qualified(name);
        try (Connection db = openJdbc(); Statement sql = db.createStatement()) {
            sql.execute("CREATE TABLE " + table + " (id bigint PRIMARY KEY, score int, label varchar(100))");
            try {
                sql.execute("INSERT INTO " + table + " VALUES (101,10,'a'),(102,20,'b')");
                sql.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
                List<TapTable> models = new ArrayList<>();
                connector.discoverSchema(nodeContext(), List.of(name), 10, models::addAll);
                registerTable(models.get(0));
                sql.execute("SELECT pg_create_physical_replication_slot('" + name + "', true)");
                java.util.concurrent.atomic.AtomicBoolean alive = new java.util.concurrent.atomic.AtomicBoolean(true);
                java.util.concurrent.atomic.AtomicReference<Throwable> error = new java.util.concurrent.atomic.AtomicReference<>();
                List<TapEvent> events = new java.util.concurrent.CopyOnWriteArrayList<>();
                io.tapdata.connector.postgres.cdc.physical.PhysicalWalLogMiner miner =
                        new io.tapdata.connector.postgres.cdc.physical.PhysicalWalLogMiner(connector.postgresJdbcContext, nodeContext().getLog());
                miner.useSlot(name).watch(new ArrayList<>(List.of(name)), nodeContext().getTableMap())
                        .registerConsumer(io.tapdata.pdk.apis.consumer.StreamReadConsumer.create((batch, offset) -> events.addAll(batch)), 1);
                Thread reader = new Thread(() -> {
                    try {
                        miner.startMiner(alive::get);
                    } catch (Throwable failure) {
                        error.set(failure);
                    }
                });
                reader.setDaemon(true);
                reader.start();
                try {
                    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
                    while (error.get() == null && System.nanoTime() < deadline) {
                        try (ResultSet rows = sql.executeQuery("SELECT active FROM pg_replication_slots WHERE slot_name='" + name + "'")) {
                            if (rows.next() && rows.getBoolean(1)) break;
                        }
                        Thread.sleep(100);
                    }
                    sql.execute("UPDATE " + table + " SET score=11 WHERE id=101");
                    sql.execute("DELETE FROM " + table + " WHERE id=102");
                    sql.execute("INSERT INTO " + table + " VALUES (777,0,'marker')");
                    while (error.get() == null && System.nanoTime() < deadline
                            && events.stream().noneMatch(TapInsertRecordEvent.class::isInstance)) {
                        Thread.sleep(100);
                    }
                    boolean updated = false;
                    boolean deleted = false;
                    boolean marker = false;
                    for (TapEvent event : events) {
                        if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent) {
                            Map<String, Object> row = ((io.tapdata.entity.event.dml.TapUpdateRecordEvent) event).getAfter();
                            Assertions.assertNotNull(row);
                            Assertions.assertEquals("11", String.valueOf(row.get("score")));
                            updated = true;
                        } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent) {
                            Map<String, Object> row = ((io.tapdata.entity.event.dml.TapDeleteRecordEvent) event).getBefore();
                            Assertions.assertNotNull(row);
                            Assertions.assertEquals("102", String.valueOf(row.get("id")));
                            deleted = true;
                        } else if (event instanceof TapInsertRecordEvent) {
                            marker = true;
                        }
                    }
                    if (error.get() != null) {
                        Throwable cause = error.get();
                        while (cause.getCause() != null) cause = cause.getCause();
                        if (!String.valueOf(cause.getMessage()).contains("Missing WAL row")) throw error.get();
                        Assertions.assertFalse(marker);
                    } else {
                        Assertions.assertTrue(updated && deleted && marker, events.toString());
                    }
                } finally {
                    alive.set(false);
                    reader.interrupt();
                    reader.join(10000);
                }
            } finally {
                sql.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='" + name + "'");
                sql.execute("DROP TABLE " + table);
            }
        }
    }
    @Test
    void rejectsAlternateReplicaIdentity() throws Exception {
        PostgresConnector connector = (PostgresConnector) context.getConnector();
        org.junit.jupiter.api.Assumptions.assumeTrue("pgoutput".equals(connector.postgresConfig.getLogPluginName()));
        String table = "identity_" + randomSuffix();
        String index = table + "_alt";
        try (Connection db = openJdbc(); Statement sql = db.createStatement()) {
            sql.execute("CREATE TABLE " + qualified(table) + " (id int PRIMARY KEY, alt_key int NOT NULL)");
            try {
                sql.execute("CREATE UNIQUE INDEX " + index + " ON " + qualified(table) + "(alt_key)");
                sql.execute("ALTER TABLE " + qualified(table) + " REPLICA IDENTITY USING INDEX " + index);
                io.tapdata.connector.postgres.cdc.PostgresCdcRunner runner =
                        new io.tapdata.connector.postgres.cdc.PostgresCdcRunner(connector.postgresJdbcContext, nodeContext());
                List<String> tables = new ArrayList<>();
                tables.add(table);
                UnsupportedOperationException failure = Assertions.assertThrows(UnsupportedOperationException.class,
                        () -> runner.watch(tables));
                Assertions.assertTrue(failure.getMessage().contains(table));
                // A watched parent can expand to a child that has its own replica identity.
                TapTable parent = new TapTable(table + "_parent");
                io.tapdata.entity.schema.partition.TapPartition partition = new io.tapdata.entity.schema.partition.TapPartition();
                io.tapdata.entity.schema.partition.TapSubPartitionTableInfo child =
                        new io.tapdata.entity.schema.partition.TapSubPartitionTableInfo();
                child.setTableName(table);
                partition.setSubPartitionTableInfo(List.of(child));
                parent.setPartitionInfo(partition);
                registerTable(parent);
                Assertions.assertThrows(UnsupportedOperationException.class,
                        () -> runner.watch(new ArrayList<>(List.of(parent.getId()))));
                Assertions.assertThrows(UnsupportedOperationException.class,
                        () -> runner.watch(Map.of(schemaName(), new ArrayList<>(List.of(parent.getId())))));
                sql.execute("ALTER TABLE " + qualified(table) + " REPLICA IDENTITY DEFAULT");
                Assertions.assertDoesNotThrow(() -> runner.watch(tables));
                sql.execute("ALTER TABLE " + qualified(table) + " REPLICA IDENTITY FULL");
                Assertions.assertDoesNotThrow(() -> runner.watch(tables));
            } finally {
                sql.execute("DROP TABLE " + qualified(table));
            }
        }
    }


    @Test
    @DisplayName("普通视图发现仅暴露投影列，保留视图注释且不纳入物化视图")
    void should_discover_and_read_ordinary_view_with_projected_columns() throws Throwable {
        String suffix = randomSuffix();
        String base = "tap13227_base_" + suffix;
        String view = "tap13227_view_" + suffix;
        String materialized = "tap13227_mat_" + suffix;
        try (Connection connection = openJdbc(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + qualified(base) + " (id bigint primary key, name text, wm bigint, secret text)");
            statement.execute("INSERT INTO " + qualified(base) + " VALUES (1,'A',10,'hidden'),(2,'B',20,'hidden')");
            statement.execute("CREATE VIEW " + qualified(view) + " AS SELECT id,name,wm FROM " + qualified(base));
            statement.execute("COMMENT ON VIEW " + qualified(view) + " IS 'public projection'");
            statement.execute("COMMENT ON COLUMN " + qualified(view) + ".name IS 'visible name'");
            statement.execute("CREATE MATERIALIZED VIEW " + qualified(materialized) + " AS SELECT id FROM " + qualified(base));
            PostgresConnector derived = new PostgresConnector() { };
            try {
                derived.onStart(nodeContext());
                List<TapTable> inherited = new ArrayList<>();
                derived.discoverSchema(nodeContext(), List.of(base, view, materialized), 10, inherited::addAll);
                Assertions.assertEquals(1, inherited.size());
                Assertions.assertEquals(base, inherited.get(0).getId());
                Assertions.assertNotEquals("view", inherited.get(0).getType());
            } finally {
                derived.onStop(nodeContext());
            }
            PostgresConnector connector = startConnector(false);
            try {
                List<TapTable> tables = new ArrayList<>();
                connector.discoverSchema(nodeContext(), List.of(base, view, materialized), 1, tables::addAll);
                Assertions.assertEquals(2, tables.size());
                TapTable model = tables.stream().filter(t -> view.equals(t.getId())).findFirst().orElseThrow();
                Assertions.assertEquals("view", model.getType());
                Assertions.assertEquals("public projection", model.getComment());
                Assertions.assertEquals(java.util.Set.of("id", "name", "wm"), model.getNameFieldMap().keySet());
                Assertions.assertEquals("visible name", model.getNameFieldMap().get("name").getComment());
                Assertions.assertTrue(model.primaryKeys() == null || model.primaryKeys().isEmpty());
                Assertions.assertEquals(2, count(connection, view));
                ConnectorFunctions functions = new ConnectorFunctions();
                connector.registerCapabilities(functions, new TapCodecsRegistry());
                List<TapEvent> snapshot = new ArrayList<>();
                functions.getBatchReadFunction().batchRead(nodeContext(), model, null, 1,
                        (events, offset) -> snapshot.addAll(events));
                Assertions.assertEquals(2, snapshot.size());
                snapshot.forEach(event -> {
                    Assertions.assertTrue(event instanceof TapInsertRecordEvent);
                    Assertions.assertEquals(java.util.Set.of("id", "name", "wm"),
                            ((TapInsertRecordEvent) event).getAfter().keySet());
                });
                List<Map<String, Object>> rows = new ArrayList<>();
                connector.queryByAdvanceFilterWithOffset(nodeContext(), TapAdvanceFilter.create(), model,
                        result -> rows.addAll(result.getResults()));
                Assertions.assertEquals(2, rows.size());
                rows.forEach(row -> Assertions.assertEquals(java.util.Set.of("id", "name", "wm"), row.keySet()));
                statement.execute("INSERT INTO " + qualified(base) + " VALUES (3,'C',30,'hidden')");
                statement.execute("UPDATE " + qualified(base) + " SET name='A2',wm=40 WHERE id=1");
                rows.clear();
                connector.queryByAdvanceFilterWithOffset(nodeContext(),
                        TapAdvanceFilter.create().op(QueryOperator.gt("wm", 20L)), model,
                        result -> rows.addAll(result.getResults()));
                Assertions.assertEquals(2, rows.size());
                Assertions.assertTrue(rows.stream().anyMatch(row -> "A2".equals(row.get("name"))));
                Assertions.assertTrue(rows.stream().anyMatch(row -> "C".equals(row.get("name"))));
                for (long watermark : List.of(20L, 30L)) {
                    rows.clear();
                    connector.queryByAdvanceFilterWithOffset(nodeContext(), TapAdvanceFilter.create()
                                    .op(QueryOperator.gt("wm", watermark)).sort(SortOn.ascending("wm")).limit(1),
                            model, result -> rows.addAll(result.getResults()));
                    Assertions.assertEquals(1, rows.size());
                    Assertions.assertEquals(watermark + 10L, ((Number) rows.get(0).get("wm")).longValue());
                }
                rows.clear();
                connector.queryByAdvanceFilterWithOffset(nodeContext(),
                        TapAdvanceFilter.create().op(QueryOperator.gt("wm", 40L)), model,
                        result -> rows.addAll(result.getResults()));
                Assertions.assertTrue(rows.isEmpty());
                if (connection.getMetaData().getDatabaseMajorVersion() >= 10) {
                    String parent = "tap13227_part_" + suffix;
                    String child = "tap13227_child_" + suffix;
                    try {
                        statement.execute("CREATE TABLE " + qualified(parent) + " (id bigint) PARTITION BY RANGE (id)");
                        statement.execute("CREATE TABLE " + qualified(child) + " PARTITION OF " + qualified(parent)
                                + " FOR VALUES FROM (0) TO (100)");
                        statement.execute("INSERT INTO " + qualified(parent) + " VALUES (1),(2)");
                        List<TapTable> mixed = new ArrayList<>();
                        connector.discoverSchema(nodeContext(), List.of(parent, child, view), 10, mixed::addAll);
                        Assertions.assertTrue(mixed.stream().anyMatch(t -> parent.equals(t.getId()) && t.getPartitionInfo() != null));
                        Assertions.assertTrue(mixed.stream().anyMatch(t -> view.equals(t.getId()) && "view".equals(t.getType())));
                        Assertions.assertEquals(2, count(connection, parent));
                    } finally {
                        statement.execute("DROP TABLE IF EXISTS " + qualified(parent) + " CASCADE");
                    }
                }
            } finally {
                connector.onStop(nodeContext());
            }
        } finally {
            try (Connection connection = openJdbc(); Statement statement = connection.createStatement()) {
                statement.execute("DROP MATERIALIZED VIEW IF EXISTS " + qualified(materialized));
                statement.execute("DROP VIEW IF EXISTS " + qualified(view));
                statement.execute("DROP TABLE IF EXISTS " + qualified(base));
            }
        }
    }

    protected DbForgeLeaseProvider dbForgeLeaseProvider;
    protected DataMap dbForgeConnectionConfig;

    @Test
    @DisplayName("仅授权视图的账号可发现读取且同名schema注释不串用，撤权后读取失败")
    void should_read_only_granted_view_and_isolate_schema_metadata() throws Throwable {
        String suffix = randomSuffix();
        String schema = "tap13227_a_" + suffix;
        String other = "tap13227_b_" + suffix;
        String reader = "tap13227_r_" + suffix;
        String password = UUID.randomUUID().toString();
        PostgresConnector connector = null;
        TapConnectorContext readerContext = null;
        try (Connection admin = openJdbc(); Statement statement = admin.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE SCHEMA " + other);
            statement.execute("CREATE ROLE " + reader + " LOGIN PASSWORD '" + password + "'");
            for (String name : List.of(schema, other)) {
                statement.execute("CREATE TABLE " + name + ".base (id bigint, name text, wm bigint, secret text)");
                statement.execute("INSERT INTO " + name + ".base VALUES (1,'A',10,'hidden')");
                statement.execute("CREATE VIEW " + name + ".v_public AS SELECT id,name,wm FROM " + name + ".base");
                statement.execute("COMMENT ON VIEW " + name + ".v_public IS '" + name + "'");
                statement.execute("COMMENT ON COLUMN " + name + ".v_public.name IS '" + name + "'");
            }
            statement.execute("GRANT USAGE ON SCHEMA " + schema + " TO " + reader);
            statement.execute("GRANT SELECT ON " + schema + ".v_public TO " + reader);
            DataMap config = DataMap.create();
            config.putAll(context.getConfig());
            config.put("schema", schema);
            config.put("user", reader);
            config.put("password", password);
            readerContext = new TapConnectorContext(loadSpecification("spec_postgres.json"), config,
                    DataMap.create(), new TapLog());
            readerContext.setStateMap(new TestStateMap());
            connector = new PostgresConnector();
            connector.onStart(readerContext);
            Assertions.assertEquals(1, connector.tableCount(readerContext));
            List<TapTable> models = new ArrayList<>();
            connector.discoverSchema(readerContext, List.of("v_public", "base"), 1, models::addAll);
            Assertions.assertEquals(1, models.size());
            TapTable view = models.get(0);
            Assertions.assertEquals("view", view.getType());
            Assertions.assertEquals(schema, view.getComment());
            Assertions.assertEquals(schema, view.getNameFieldMap().get("name").getComment());
            List<Map<String, Object>> rows = new ArrayList<>();
            connector.queryByAdvanceFilterWithOffset(readerContext, TapAdvanceFilter.create(), view,
                    result -> rows.addAll(result.getResults()));
            Assertions.assertEquals(1, rows.size());
            Assertions.assertEquals(java.util.Set.of("id", "name", "wm"), rows.get(0).keySet());
            String url = "jdbc:postgresql://" + config.getString("host") + ":" + config.getValue("port", 5432)
                    + "/" + config.getString("database");
            try (Connection read = DriverManager.getConnection(url, reader, password); Statement denied = read.createStatement()) {
                Assertions.assertThrows(SQLException.class, () -> denied.executeQuery("SELECT * FROM " + schema + ".base"));
                Assertions.assertThrows(SQLException.class, () -> denied.executeQuery("SELECT * FROM " + other + ".v_public"));
            }
            statement.execute("REVOKE SELECT ON " + schema + ".v_public FROM " + reader);
            Assertions.assertEquals(0, connector.tableCount(readerContext));
            PostgresConnector active = connector;
            TapConnectorContext activeContext = readerContext;
            Assertions.assertThrows(SQLException.class, () -> active.queryByAdvanceFilterWithOffset(
                    activeContext, TapAdvanceFilter.create(), view, result -> {}));
        } finally {
            try {
                if (connector != null) connector.onStop(readerContext);
            } finally {
                try (Connection admin = openJdbc(); Statement statement = admin.createStatement()) {
                    statement.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
                    statement.execute("DROP SCHEMA IF EXISTS " + other + " CASCADE");
                    statement.execute("DROP ROLE IF EXISTS " + reader);
                }
            }
        }
    }

    @Override
    protected PerformanceAdapter createPerformanceAdapter() {
        return new PostgresPerformanceAdapter(context.getConfig());
    }

    @Override
    protected TpccAdapter createTpccAdapter() {
        return new PostgresTpccAdapter(context.getConfig());
    }

    @Override
    protected ConnectorVerifier createVerifier() {
        ConnectorVerifier verifier = super.createVerifier();
        if (!(verifier instanceof JdbcVerifier)) {
            return verifier;
        }
        return new PostgresJdbcVerifier(((JdbcVerifier) verifier).jdbcContext(), context.getConfig().getString("schema"));
    }

    @Override
    protected TestTableSpec createTestTableSpec() {
        return TestTableSpec.builder()
                .tableName(TestTableSpec.randomTableName("TAP_POSTGRES_IT_"))
                .addField(TestFieldSpec.builder().name("id").dataType("BIGINT").testDataType(TestDataType.BIGINT).primaryKey(true).build())
                .addField(TestFieldSpec.builder().name("c_int").dataType("INTEGER").testDataType(TestDataType.INT).build())
                .addField(TestFieldSpec.builder().name("c_bigint").dataType("BIGINT").testDataType(TestDataType.BIGINT).build())
                .addField(TestFieldSpec.builder().name("c_varchar").dataType("VARCHAR(255)").testDataType(TestDataType.VARCHAR).build())
                .addField(TestFieldSpec.builder().name("c_decimal").dataType("DECIMAL(18,4)").testDataType(TestDataType.DECIMAL).build())
                .addField(TestFieldSpec.builder().name("c_double").dataType("DOUBLE PRECISION").testDataType(TestDataType.DOUBLE).build())
                .build();
    }

    @Override
    protected ConnectorTestContext createContext() throws Throwable {
        PostgresConnector connector = new PostgresConnector();
        DataMap config = loadConnectionConfig();
        config.put("port", Integer.parseInt(String.valueOf(config.get("port"))));
        TapLog log = new TapLog();
        TapConnectorContext nodeContext = new TapConnectorContext(loadSpecification("spec_postgres.json"), config,
                DataMap.create().kv("enableTransaction", true), log);
        nodeContext.setStateMap(new TestStateMap());
        ConnectorFunctions functions = new ConnectorFunctions();
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        connector.registerCapabilities(functions, codecRegistry);
        functions.supportCreateConstraint(null);
        functions.supportQueryConstraints(null);
        functions.supportDropConstraint(null);
        return ConnectorTestContext.builder().connector(connector).nodeContext(nodeContext)
                .connectorFunctions(functions).codecRegistry(codecRegistry).config(config).log(log).build();
    }

    @Override
    protected String rawQueryCommand(String tableName) {
        return "select * from \"public\".\"" + tableName.replace("\"", "\"\"") + "\"";
    }

    @Override
    protected String rawCountCommand(String tableName) {
        return rawQueryCommand(tableName);
    }

    protected boolean supportsSourceDdlCapture() {
        return true;
    }

    protected List<String> sourceDdlStatements(String table) {
        // PostgreSQL 需要 schema.table 格式的完整表名
        String qualifiedTable = "\"public\".\"" + table.replace("\"", "\"\"") + "\"";
        return List.of(
                "ALTER TABLE " + qualifiedTable + " ADD COLUMN c_ddl_probe varchar(64)",
                // TAP-13061 回归场景：多空格 ADD CONSTRAINT（旧版正则会误判为加列）
                "ALTER TABLE " + qualifiedTable + "  ADD  CONSTRAINT  chk_ddl_probe CHECK (c_ddl_probe IS NULL OR length(c_ddl_probe) < 100)",
                "ALTER TABLE " + qualifiedTable + " DROP CONSTRAINT chk_ddl_probe",
                "ALTER TABLE " + qualifiedTable + " RENAME COLUMN c_ddl_probe TO c_ddl_probe_new",
                "ALTER TABLE " + qualifiedTable + " DROP COLUMN c_ddl_probe_new");
    }

    @Override
    protected String sourceCompositeAddColumnsStatement(String table) {
        String qualifiedTable = "\"public\".\"" + table.replace("\"", "\"\"") + "\"";
        return "ALTER TABLE " + qualifiedTable
                + " ADD COLUMN c_composite_a VARCHAR(64), ADD COLUMN c_composite_b BIGINT";
    }

    @Override
    protected String sourceDdlInterleaveDropFieldStatement(String table) {
        String qualifiedTable = "\"public\".\"" + table.replace("\"", "\"\"") + "\"";
        return "ALTER TABLE " + qualifiedTable + " DROP COLUMN c_ddl_probe";
    }

    protected String dbForgeTopology() {
        return "single";
    }

    protected String defaultCdcMode() {
        return "postgres-logical-trigger";
    }

    protected synchronized DataMap loadConnectionConfig() throws Exception {
        String cdcMode = System.getProperty("connector.it.cdc.mode", defaultCdcMode());
        if (!DbForgeLeaseProvider.isDbForgeSelected()) {
            DataMap config = readConnectionConfig("config/postgres-connection.json");
            applyCdcMode(config, cdcMode);
            return config;
        }
        if (dbForgeConnectionConfig == null) {
            dbForgeLeaseProvider = DbForgeLeaseProvider.fromEnvironment("tapdata-postgres-connector-it");
            DbForgeLeaseProvider.Connection connection = dbForgeLeaseProvider.acquire(
                    "postgresql", "dedicated", dbForgeTopology());
            dbForgeConnectionConfig = DataMap.create();
            dbForgeConnectionConfig.put("host", connection.required("host"));
            dbForgeConnectionConfig.put("port", connection.requiredPort());
            dbForgeConnectionConfig.put("database", connection.required("database"));
            dbForgeConnectionConfig.put("schema", "public");
            dbForgeConnectionConfig.put("user", connection.firstRequired("user", "username"));
            dbForgeConnectionConfig.put("password", connection.required("password"));
            dbForgeConnectionConfig.put("slotName", "tapdata_connector_it");
            if ("efm-tde".equals(dbForgeTopology())) {
                assertDbForgeEfMEndpointIsStandby(dbForgeConnectionConfig);
                dbForgeConnectionConfig.put("deploymentMode", "master-slave");
                dbForgeConnectionConfig.put("checkCdcSlave", true);
                // DbForge's EFM TDE image wraps key.bin with OpenSSL AES-128-CBC.
                // Auto-detection can accept a wrong AES-256 unwrap if random padding happens to validate.
                dbForgeConnectionConfig.put("walTdeKeyWrapAlgorithm", "aes-128-cbc");
                LinkedHashMap<String, Object> standbyAddress = new LinkedHashMap<>();
                standbyAddress.put("host", dbForgeConnectionConfig.getString("host"));
                standbyAddress.put("port", dbForgeConnectionConfig.getInteger("port"));
                dbForgeConnectionConfig.put("masterSlaveAddress", new ArrayList<>(List.of(standbyAddress)));
                String tdeKey = connection.optional("walTdeKey");
                if (tdeKey == null) {
                    tdeKey = System.getProperty("connector.it.postgres.walTdeKey",
                            System.getenv("CONNECTOR_IT_POSTGRES_WAL_TDE_KEY"));
                }
                if (tdeKey == null || tdeKey.isBlank()) {
                    tdeKey = readTdeKeyFile(dbForgeConnectionConfig);
                }
                if (tdeKey != null && !tdeKey.isBlank()) {
                    dbForgeConnectionConfig.put("walTdeKey", tdeKey);
                }
                String tdePassword = connection.optional("walTdeKeyPassword");
                if (tdePassword == null) {
                    tdePassword = connection.optional("tde");
                }
                if (tdePassword == null) {
                    tdePassword = System.getProperty("connector.it.postgres.walTdeKeyPassword",
                            System.getenv("CONNECTOR_IT_POSTGRES_WAL_TDE_KEY_PASSWORD"));
                }
                if (tdePassword != null && !tdePassword.isBlank()) {
                    dbForgeConnectionConfig.put("walTdeKeyPassword", tdePassword);
                }
            }
            System.out.printf("[IT] DBForge PostgreSQL lease acquired: leaseId=%s, host=%s, port=%s, database=%s%n",
                    dbForgeLeaseProvider.getLeaseId(), dbForgeConnectionConfig.getString("host"),
                    dbForgeConnectionConfig.getInteger("port"), dbForgeConnectionConfig.getString("database"));
        }
        DataMap config = DataMap.create();
        config.putAll(dbForgeConnectionConfig);
        applyCdcMode(config, cdcMode);
        return config;
    }

    private String readTdeKeyFile(DataMap connectionConfig) throws SQLException {
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException error) {
            throw new SQLException("PostgreSQL JDBC driver is unavailable to the EFM IT", error);
        }
        String jdbcUrl = "jdbc:postgresql://" + connectionConfig.getString("host") + ":"
                + connectionConfig.getInteger("port") + "/" + connectionConfig.getString("database");
        try (Connection connection = DriverManager.getConnection(jdbcUrl,
                connectionConfig.getString("user"), connectionConfig.getString("password"));
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "SELECT pg_is_in_recovery(), encode(pg_read_binary_file('pg_encryption/key.bin'), 'base64')")) {
            if (!result.next()) {
                throw new SQLException("DBForge EFM PostgreSQL did not return its TDE key file");
            }
            if (!result.getBoolean(1)) {
                throw new SQLException("DBForge efm-tde endpoint did not route to a PostgreSQL standby");
            }
            return result.getString(2);
        }
    }

    private void assertDbForgeEfMEndpointIsStandby(DataMap connectionConfig) throws SQLException {
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException error) {
            throw new SQLException("PostgreSQL JDBC driver is unavailable to the EFM IT", error);
        }
        String jdbcUrl = "jdbc:postgresql://" + connectionConfig.getString("host") + ":"
                + connectionConfig.getInteger("port") + "/" + connectionConfig.getString("database");
        try (Connection connection = DriverManager.getConnection(jdbcUrl,
                connectionConfig.getString("user"), connectionConfig.getString("password"));
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT pg_is_in_recovery()")) {
            if (!result.next() || !result.getBoolean(1)) {
                throw new SQLException("DBForge efm-tde endpoint must route to a PostgreSQL standby");
            }
        }
    }

    protected String dbForgeEphemeralNamespace() {
        return System.getProperty("connector.it.dbforge.ephemeral.namespace",
                System.getenv().getOrDefault("CONNECTOR_IT_DBFORGE_EPHEMERAL_NAMESPACE", "dbforge-env-ephemeral"));
    }

    private void applyCdcMode(DataMap config, String cdcMode) {
        if (cdcMode == null || cdcMode.isBlank()) return;
        if ("postgres-logical-trigger".equalsIgnoreCase(cdcMode)) {
            config.put("logPluginName", "pgoutput");
            config.put("ddlTriggerEnable", true);
        } else if ("postgres-physical".equalsIgnoreCase(cdcMode)) {
            config.put("logPluginName", "physical");
            config.put("ddlTriggerEnable", false);
            if ("efm-tde".equals(dbForgeTopology())) {
                config.put("deploymentMode", "master-slave");
                config.put("checkCdcSlave", true);
            }
        } else {
            throw new IllegalArgumentException("Unsupported PostgreSQL CDC test mode: " + cdcMode);
        }
    }

    @AfterAll
    void releaseDbForgeLease() {
        if (dbForgeLeaseProvider == null) {
            return;
        }
        try {
            dbForgeLeaseProvider.release();
            System.out.println("[IT] DBForge PostgreSQL lease released");
        } catch (Exception error) {
            System.err.println("[IT] Failed to release DBForge PostgreSQL lease: " + error.getMessage());
        }
    }

    // ---- TAP-13194：clearTable 的 TRUNCATE CASCADE 由节点参数 cascadeTruncate 控制，dropTable 保持 CASCADE ----

    @Test
    void should_fail_truncate_referenced_parent_and_keep_child_when_cascade_truncate_off() throws Throwable {
        String suffix = randomSuffix();
        String parent = "tap13194_p_" + suffix;
        String child = "tap13194_c_" + suffix;
        try (Connection connection = openJdbc()) {
            createParentChild(connection, parent, child);
            PostgresConnector connector = startConnector(false);
            try {
                Assertions.assertThrows(SQLException.class, () -> connector.clearTable(nodeContext(), clearEvent(parent)));
            } finally {
                connector.onStop(nodeContext());
            }
            Assertions.assertEquals(2, count(connection, parent));
            Assertions.assertEquals(3, count(connection, child));
        } finally {
            dropQuietly(child, parent);
        }
    }

    @Test
    void should_truncate_parent_and_child_when_cascade_truncate_on() throws Throwable {
        String suffix = randomSuffix();
        String parent = "tap13194_p_" + suffix;
        String child = "tap13194_c_" + suffix;
        try (Connection connection = openJdbc()) {
            createParentChild(connection, parent, child);
            PostgresConnector connector = startConnector(true);
            try {
                connector.clearTable(nodeContext(), clearEvent(parent));
            } finally {
                connector.onStop(nodeContext());
            }
            Assertions.assertEquals(0, count(connection, parent));
            Assertions.assertEquals(0, count(connection, child));
        } finally {
            dropQuietly(child, parent);
        }
    }

    @Test
    void should_keep_drop_cascade_when_cascade_truncate_off() throws Throwable {
        String suffix = randomSuffix();
        String parent = "tap13194_p_" + suffix;
        String child = "tap13194_c_" + suffix;
        try (Connection connection = openJdbc()) {
            createParentChild(connection, parent, child);
            PostgresConnector connector = startConnector(false);
            try {
                connector.dropTable(nodeContext(), dropEvent(parent));
            } finally {
                connector.onStop(nodeContext());
            }
            Assertions.assertFalse(tableExists(connection, parent));
            Assertions.assertEquals(3, count(connection, child));
            Assertions.assertEquals(0, foreignKeyCount(connection, child));
        } finally {
            dropQuietly(child, parent);
        }
    }

    @Test
    void should_clear_and_drop_plain_table_when_cascade_truncate_off() throws Throwable {
        String table = "tap13194_t_" + randomSuffix();
        try (Connection connection = openJdbc()) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE " + qualified(table) + " (id int primary key, v varchar(32))");
                statement.execute("INSERT INTO " + qualified(table) + " VALUES (1,'a'),(2,'b')");
            }
            PostgresConnector connector = startConnector(false);
            try {
                connector.clearTable(nodeContext(), clearEvent(table));
                Assertions.assertEquals(0, count(connection, table));
                connector.dropTable(nodeContext(), dropEvent(table));
            } finally {
                connector.onStop(nodeContext());
            }
            Assertions.assertFalse(tableExists(connection, table));
        } finally {
            dropQuietly(table);
        }
    }

    // ---- TAP-13224：同步账号对被引用表无权限时，外键被引用列名不能丢失 ----

    @Test
    void should_discover_reference_key_when_referenced_table_not_granted() throws Throwable {
        String suffix = randomSuffix();
        String parent = "tap13224_p_" + suffix;
        String child = "tap13224_c_" + suffix;
        String role = "tap13224_u_" + suffix;
        String password = "P" + UUID.randomUUID().toString().replace("-", "");
        try (Connection connection = openJdbc(); Statement statement = connection.createStatement()) {
            createParentChild(connection, parent, child);
            statement.execute("CREATE ROLE " + role + " LOGIN PASSWORD '" + password + "'");
            statement.execute("GRANT USAGE ON SCHEMA \"" + schemaName() + "\" TO " + role);
            statement.execute("GRANT SELECT ON " + qualified(child) + " TO " + role);

            DataMap restricted = DataMap.create();
            restricted.putAll(context.getConfig());
            restricted.put("user", role);
            restricted.put("password", password);
            PostgresConfig config = (PostgresConfig) new PostgresConfig().load(restricted);
            try (PostgresJdbcContext jdbcContext = new PostgresJdbcContext(config)) {
                List<DataMap> foreignKeys = jdbcContext.queryAllForeignKeys(List.of(child));
                Assertions.assertEquals(1, foreignKeys.size());
                Assertions.assertEquals(parent, foreignKeys.get(0).getString("referencesTableName"));
                Assertions.assertEquals("pid", foreignKeys.get(0).getString("fk"));
                Assertions.assertEquals("id", foreignKeys.get(0).getString("rfk"));
            }
        } finally {
            dropQuietly(child, parent);
            dropRoleQuietly(role);
        }
    }

    private void dropRoleQuietly(String role) {
        try (Connection connection = openJdbc(); Statement statement = connection.createStatement()) {
            statement.execute("DROP OWNED BY " + role);
            statement.execute("DROP ROLE IF EXISTS " + role);
        } catch (SQLException ignored) {
            // best-effort cleanup
        }
    }

    private PostgresConnector startConnector(boolean cascadeTruncate) throws Throwable {
        DataMap nodeConfig = nodeContext().getNodeConfig();
        if (nodeConfig == null) {
            nodeConfig = DataMap.create();
            nodeContext().setNodeConfig(nodeConfig);
        }
        nodeConfig.put("cascadeTruncate", cascadeTruncate);
        PostgresConnector connector = new PostgresConnector();
        connector.init(nodeContext());
        return connector;
    }

    private Connection openJdbc() throws SQLException {
        DataMap config = context.getConfig();
        String url = "jdbc:postgresql://" + config.getString("host") + ":" + config.getValue("port", 5432)
                + "/" + config.getString("database");
        return DriverManager.getConnection(url, config.getString("user"), config.getString("password"));
    }

    private String schemaName() {
        String schema = context.getConfig().getString("schema");
        return schema == null || schema.isEmpty() ? "public" : schema;
    }

    private String qualified(String table) {
        return "\"" + schemaName() + "\".\"" + table + "\"";
    }

    private void createParentChild(Connection connection, String parent, String child) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + qualified(parent) + " (id int primary key)");
            statement.execute("CREATE TABLE " + qualified(child) + " (id int primary key, pid int REFERENCES "
                    + qualified(parent) + "(id))");
            statement.execute("INSERT INTO " + qualified(parent) + " VALUES (1),(2)");
            statement.execute("INSERT INTO " + qualified(child) + " VALUES (1,1),(2,1),(3,2)");
        }
    }

    private long count(Connection connection, String table) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM " + qualified(table))) {
            resultSet.next();
            return resultSet.getLong(1);
        }
    }

    private boolean tableExists(Connection connection, String table) throws SQLException {
        try (ResultSet resultSet = connection.getMetaData().getTables(null, schemaName(), table, null)) {
            return resultSet.next();
        }
    }

    private int foreignKeyCount(Connection connection, String table) throws SQLException {
        int count = 0;
        try (ResultSet resultSet = connection.getMetaData().getImportedKeys(null, schemaName(), table)) {
            while (resultSet.next()) {
                count++;
            }
        }
        return count;
    }

    private void dropQuietly(String... tables) {
        try (Connection connection = openJdbc(); Statement statement = connection.createStatement()) {
            for (String table : tables) {
                statement.execute("DROP TABLE IF EXISTS " + qualified(table) + " CASCADE");
            }
        } catch (SQLException ignored) {
            // best-effort cleanup
        }
    }

    private static String randomSuffix() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    private static TapClearTableEvent clearEvent(String table) {
        TapClearTableEvent event = new TapClearTableEvent();
        event.setTableId(table);
        return event;
    }

    private static TapDropTableEvent dropEvent(String table) {
        TapDropTableEvent event = new TapDropTableEvent();
        event.setTableId(table);
        return event;
    }
}
