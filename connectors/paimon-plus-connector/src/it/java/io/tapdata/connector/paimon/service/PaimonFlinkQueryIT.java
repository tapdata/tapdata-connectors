package io.tapdata.connector.paimon.service;

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.entity.logger.Log;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.paimon.flink.FlinkCatalog;
import org.apache.paimon.flink.FlinkCatalogFactory;
import org.apache.paimon.catalog.*;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.*;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class PaimonFlinkQueryIT {
    @TempDir Path temp;
    private final PaimonFlinkQueryExecutor executor = new PaimonFlinkQueryExecutor();
    private final PaimonStopResources resources = new PaimonStopResources();
    private final PaimonStopController controller = new PaimonStopController("integration", 180, 120, 30);

    static CatalogContext context(Path dir) {
        Options options = new Options();
        options.set("warehouse", dir.toAbsolutePath().toString());
        return CatalogContext.create(options);
    }

    static void seed(Path dir) throws Exception {
        seed(dir, "orders");
    }

    private static void seed(Path dir, String table) throws Exception {
        try (Catalog catalog = CatalogFactory.createCatalog(context(dir))) {
            catalog.createDatabase("sample", true);
            Identifier name = Identifier.create("sample", table);
            catalog.createTable(name, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).column("amount", DataTypes.DECIMAL(18, 4))
                    .column("p", DataTypes.INT()).primaryKey("id", "p").partitionKeys("p")
                    .option("scan.parallelism", "2").option("bucket", "1").option("write-buffer-size", "8mb").build(), false);
            StreamWriteBuilder builder = catalog.getTable(name).newStreamWriteBuilder();
            try (StreamTableWrite write = builder.newWrite(); StreamTableCommit commit = builder.newCommit()) {
                for (long i = 1; i <= 2005; i++) {
                    write.write(GenericRow.of(i, i % 3 == 0 ? null : BinaryString.fromString(i % 3 == 1 ? "west" : "east"),
                            Decimal.fromBigDecimal(BigDecimal.valueOf(i, 2), 18, 4), (int) (i % 2)));
                }
                commit.commit(1L, write.prepareCommit(false, 1L));
            }
        }
    }

    private Object execute(String sql, Map<String,Object> params, Consumer<Object> consumer) throws Exception {
        return executor.execute(sql, "sample", () -> context(temp), new PaimonQueryLimits(params),
                consumer, consumer == null ? 0 : 400, resources, controller);
    }

    @Test
    void queriesExistingDatabaseWithoutCreatingDefaultDatabase() throws Exception {
        seed(temp);
        Path defaultDatabase = temp.resolve("default.db");
        assertFalse(Files.exists(defaultDatabase));
        assertEquals(2005L, execute("SELECT COUNT(1) FROM orders", Map.of(), null));
        assertFalse(Files.exists(defaultDatabase), "a query must not create a separate database");
    }

    @Test
    void countsLargeTableWithLegacyPredicatesAndAliases() throws Exception {
        seed(temp, "large");
        assertEquals(2005L, execute("SELECT COUNT(1) FROM large", Map.of(), null));
        assertEquals(668L, execute("SELECT COUNT(1) FROM (SELECT * FROM large WHERE region IS NULL)", Map.of(), null));
        assertEquals(669L, execute("SELECT COUNT(1) FROM (SELECT * FROM large WHERE region='west') AS c", Map.of(), null));
        assertEquals(0L, execute("SELECT COUNT(1) FROM large WHERE region LIKE ''", Map.of(), null));
        assertEquals(1337L, execute("SELECT COUNT(1) FROM large WHERE region NOT LIKE ''", Map.of(), null));
        assertThrows(IllegalArgumentException.class, () -> execute(
                "SELECT COUNT(1) FROM large WHERE NOT (region LIKE 'we%' OR id=1)", Map.of(), null));
    }

    // The local Flink worker shares this counter with the test, even after operator serialization.
    private static final AtomicInteger UPSTREAM_ROWS = new AtomicInteger();

    @Test
    void scanLimitStopsUpstreamAtTheFirstExcessRow() throws Exception {
        seed(temp);
        StreamTableEnvironment tables = PaimonFlinkQueryExecutor.environment();
        FlinkCatalog catalog = FlinkCatalogFactory.createCatalog("lake", context(temp), getClass().getClassLoader());
        try {
            tables.registerCatalog("lake", catalog);
            tables.useCatalog("lake");
            tables.useDatabase("sample");
            org.apache.paimon.table.Table source = catalog.catalog().getTable(Identifier.create("sample", "orders"));
            PaimonFlinkSqlPlanner.Plan plan = new PaimonFlinkSqlPlanner("SELECT SUM(id) AS total FROM orders")
                    .bind(source.rowType(), source.partitionKeys(), source.primaryKeys(), true);
            for (int limit : List.of(10, 1000)) {
                UPSTREAM_ROWS.set(0);
                DataStream<Row> rows = tables.toDataStream(tables.sqlQuery(plan.input));
                DataStream<Row> measured = rows.map(row -> {
                    UPSTREAM_ROWS.incrementAndGet();
                    return row;
                }).returns(rows.getType()).setParallelism(1);
                PaimonQueryLimits limits = new PaimonQueryLimits(Map.of("maxScanRows", limit));
                DataStream<Row> checked = measured.transform("PaimonQueryLimits-" + UUID.randomUUID(), rows.getType(),
                        new PaimonQueryGuard(limits, plan, List.of("id"))).setParallelism(1);
                String view = "limited_" + limit;
                tables.createTemporaryView(view, tables.fromDataStream(checked));
                try (CloseableIterator<Row> result = tables.sqlQuery("SELECT SUM(id) FROM " + view).execute().collect()) {
                    assertThrows(RuntimeException.class, result::hasNext);
                }
                assertEquals(limit + 1, UPSTREAM_ROWS.get(), "a blocking exchange would consume all 2005 rows");
            }
        } finally {
            catalog.close();
        }
    }

    @Test
    void boundedSourceLimitsAndCallbackRecovery() throws Exception {
        seed(temp);
        List<Integer> sizes = new ArrayList<>();
        execute("SELECT id FROM orders WHERE p IN (0,1)", Map.of("maxScanRows", 2005),
                batch -> sizes.add(((List<?>) batch).size()));
        assertEquals(List.of(400,400,400,400,400,5), sizes);
        assertEquals(1002L, execute("SELECT COUNT(1) FROM orders WHERE p=0", Map.of("maxScanRows", 1002), null));
        IllegalStateException failure = assertThrows(IllegalStateException.class, () ->
                execute("SELECT SUM(amount) FROM orders WHERE p=0", Map.of("maxScanRows", 1001), null));
        assertTrue(failure.getMessage().contains("maxScanRows=1001"), failure.getMessage());
        List<Object> empty = new ArrayList<>();
        execute("SELECT id FROM orders WHERE id < 0", Map.of(), empty::add);
        assertEquals(List.of(List.of()), empty);
        assertTrue(resources.isEmpty());
    }

    @Test
    void cancelledRequestReleasesItsOwnResources() throws Exception {
        seed(temp);
        Set<Thread> before = PaimonFlinkQueryLifecycleIT.hooks();
        AtomicReference<Runnable> cancel = new AtomicReference<>();
        Map<String,Object> params = Map.of("inspectRegisterCancel", (Consumer<Runnable>) cancel::set);
        List<Object> batches = new ArrayList<>();
        assertThrows(CancellationException.class, () -> execute("SELECT id FROM orders WHERE id>0", params, b -> {
            batches.add(b);
            cancel.get().run();
        }));
        assertEquals(1, batches.size());
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!resources.isEmpty() && System.nanoTime() < until) Thread.sleep(20);
        assertTrue(resources.isEmpty());
        PaimonFlinkQueryLifecycleIT.awaitHooks(before);
        assertEquals(2005L, execute("SELECT COUNT(1) FROM orders", Map.of(), null));
    }

    @Test
    void timeoutCancelsRunningFlinkJobWithoutWaitingForCollect() throws Exception {
        seed(temp);
        Set<Thread> before = PaimonFlinkQueryLifecycleIT.hooks();
        StreamTableEnvironment tables = PaimonFlinkQueryExecutor.environment();
        FlinkCatalog catalog = FlinkCatalogFactory.createCatalog("sample_lake", context(temp), getClass().getClassLoader());
        try {
            tables.registerCatalog("sample_lake", catalog);
            tables.useCatalog("sample_lake");
            tables.useDatabase("sample");
            DataStream<Row> input = tables.toDataStream(tables.sqlQuery(
                    "SELECT id FROM orders /*+ OPTIONS('scan.parallelism'='1') */"));
            org.apache.paimon.table.Table source = catalog.catalog().getTable(Identifier.create("sample", "orders"));
            PaimonFlinkSqlPlanner.Plan plan = new PaimonFlinkSqlPlanner("SELECT id FROM orders")
                    .bind(source.rowType(), source.partitionKeys(), source.primaryKeys(), true);
            DataStream<Row> guarded = input.transform("PaimonQueryLimits-" + UUID.randomUUID(), input.getType(),
                    new PaimonQueryGuard(new PaimonQueryLimits(Map.of()), plan, List.of("id"))).setParallelism(1);
            DataStream<Row> slow = guarded.map(row -> {
                Thread.sleep(5);
                return row;
            }).returns(input.getType()).setParallelism(1);
            tables.createTemporaryView("slow", tables.fromDataStream(slow));
            try (CloseableIterator<Row> warm = tables.sqlQuery("SELECT COUNT(*) FROM orders").execute().collect()) {
                assertEquals(2005L, warm.next().getField(0));
            }
            for (int run = 0; run < 5; run++) {
                PaimonQueryLimits limits = new PaimonQueryLimits(Map.of("queryTimeoutSeconds", 3));
                PaimonQueryHandle handle = new PaimonQueryHandle(limits, null);
                handle.register();
                TableResult result = tables.sqlQuery("SELECT COUNT(*) FROM slow").execute();
                handle.bind(result.getJobClient().orElseThrow());
                CompletableFuture<Void> cleanup = CompletableFuture.runAsync(() -> {
                    try (CloseableIterator<Row> iterator = result.collect()) {
                        if (iterator.hasNext()) handle.fail(new AssertionError("slow query completed before deadline"));
                    } catch (Exception failure) {
                        handle.fail(failure);
                    } finally {
                        handle.awaitTerminal();
                        handle.finish();
                    }
                });
                assertThrows(java.sql.SQLTimeoutException.class, handle::receive);
                long elapsed = limits.elapsedMillis();
                cleanup.get(5, TimeUnit.SECONDS);
                System.out.println("timeoutMs=" + elapsed + " cleanupMs=" + (limits.elapsedMillis() - elapsed));
                assertTrue(elapsed < 4000);
                PaimonFlinkQueryLifecycleIT.awaitHooks(before);
            }
        } finally { catalog.close(); }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named = "PAIMON_RUSTFS_TEST", matches = "true")
    void queryOverIsolatedObjectStorage() throws Exception {
        String endpoint = System.getenv("PAIMON_S3_ENDPOINT");
        String key = System.getenv("PAIMON_S3_ACCESS_KEY"), secret = System.getenv("PAIMON_S3_SECRET_KEY");
        String bucket = "paimon-query-" + UUID.randomUUID();
        AmazonS3 s3 = AmazonS3ClientBuilder.standard().withEndpointConfiguration(
                new AwsClientBuilder.EndpointConfiguration(endpoint, "us-east-1"))
                .withPathStyleAccessEnabled(true).withChunkedEncodingDisabled(true)
                .withCredentials(new AWSStaticCredentialsProvider(new BasicAWSCredentials(key, secret))).build();
        try { s3.createBucket(bucket); } finally { s3.shutdown(); }
        Options options = new Options();
        options.set("warehouse", "s3://" + bucket + "/warehouse");
        options.set("s3.endpoint", endpoint);
        options.set("s3.access-key", key);
        options.set("s3.secret-key", secret);
        options.set("s3.path.style.access", "true");
        options.set("s3.region", "us-east-1");
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("sample", true);
            Identifier id = Identifier.create("sample", "orders");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("write-buffer-size", "8mb").build(), false);
            BatchWriteBuilder builder = catalog.getTable(id).newBatchWriteBuilder();
            try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                writer.write(GenericRow.of(1));
                writer.write(GenericRow.of(2));
                commit.commit(writer.prepareCommit());
            }
        }
        String sql = "SELECT AVG(id) AS mean_id FROM orders WHERE id >= 1";
        Object expected = List.of(Map.of("mean_id", new BigDecimal("1.5")));
        assertEquals(expected, executor.execute(sql, "sample", () -> CatalogContext.create(options),
                new PaimonQueryLimits(Map.of()), null, 0, resources, controller));
        for (String scheme : List.of("s3", "s3a")) {
            PaimonConfig config = new PaimonConfig();
            config.setStorageType("s3");
            config.setWarehouse(scheme + "://" + bucket + "/warehouse");
            config.setDatabase("sample");
            config.setS3Endpoint(endpoint);
            config.setS3AccessKey(key);
            config.setS3SecretKey(secret);
            config.setS3Region("us-east-1");
            config.setDiskTmpDir(temp.resolve("spill").toString());
            Log log = mock(Log.class);
            PaimonService service = new PaimonService(config, log);
            try {
                service.init();
                assertEquals(expected, service.executeQuery(sql, log));
            } finally { service.close(); }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void floatingAndBinaryOrderingUseTheLegacyComparison() throws Exception {
        try (Catalog catalog = CatalogFactory.createCatalog(context(temp))) {
            catalog.createDatabase("sample", true);
            Identifier name = Identifier.create("sample", "specials");
            catalog.createTable(name, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("v", DataTypes.DOUBLE()).column("payload", DataTypes.BYTES())
                    .primaryKey("id").option("bucket", "1").option("write-buffer-size", "8mb").build(), false);
            BatchWriteBuilder builder = catalog.getTable(name).newBatchWriteBuilder();
            try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                int id = 0;
                for (Double value : List.of(-0d, 0d, Double.NaN, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                    writer.write(GenericRow.of(++id, value, new byte[]{(byte) (id == 1 ? 255 : 1)}));
                }
                commit.commit(writer.prepareCommit());
            }
        }
        List<Map<String, Object>> groups = (List<Map<String, Object>>) execute(
                "SELECT v, COUNT(*) AS n FROM specials GROUP BY v ORDER BY v", Map.of("allowFullScan", true, "maxGroups", 4), null);
        assertEquals(4, groups.size());
        assertEquals(2L, groups.get(1).get("n"));
        assertEquals(0d, groups.get(1).get("v"));
        assertEquals(Double.NaN, groups.get(3).get("v"));
        List<Map<String, Object>> values = (List<Map<String, Object>>) execute(
                "SELECT MIN(v) AS lo, MAX(v) AS hi, MIN(payload) AS a, MAX(payload) AS b FROM specials",
                Map.of("allowFullScan", true), null);
        assertEquals(Double.NEGATIVE_INFINITY, values.get(0).get("lo"));
        assertEquals(Double.NaN, values.get(0).get("hi"));
        assertArrayEquals(new byte[]{1}, (byte[]) values.get(0).get("a"));
        assertArrayEquals(new byte[]{-1}, (byte[]) values.get(0).get("b"));
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () ->
                execute("SELECT SUM(v) AS total FROM specials", Map.of("allowFullScan", true), null));
        assertTrue(error.getMessage().contains("requires finite numeric values"));
    }
}
