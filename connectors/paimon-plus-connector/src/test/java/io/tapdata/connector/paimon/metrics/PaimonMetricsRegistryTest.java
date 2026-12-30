package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.service.PaimonService;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.PaimonTableWriteContextFactory;
import io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory;
import io.tapdata.entity.event.dml.*;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.*;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Consumer;

class PaimonMetricsRegistryTest {
    @TempDir Path temp;

    @SuppressWarnings("unchecked")
    static <T> T field(Object obj, String name) throws Exception {
        Field f = obj.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return (T) f.get(obj);
    }

    static void set(Object obj, String name, Object value) throws Exception {
        Field f = obj.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(obj, value);
    }

    static final class Local implements AutoCloseable {
        final AtomicLong clock = new AtomicLong(System.nanoTime());
        final List<PaimonMetricEvent> events = new CopyOnWriteArrayList<>();
        final List<String> taskLines = new CopyOnWriteArrayList<>();
        final PaimonService service;
        final PaimonMetricsCoordinator metrics;
        final PaimonStopController stop;
        final Catalog catalog;
        final TapConnectorContext context = mock(TapConnectorContext.class);
        final PaimonConfig config = new PaimonConfig();
        final Map<String, PaimonTableWriteContext> writers;

        Local(Path temp) throws Exception {
            this(temp, true, ignored -> {});
        }

        @SuppressWarnings("unchecked")
        Local(Path temp, boolean enabled, Consumer<Object> callback) throws Exception {
            this(temp, enabled, callback, false);
        }

        Local(
                Path temp,
                boolean enabled,
                Consumer<Object> callback,
                boolean realTime,
                PaimonMetricsSink... extra)
                throws Exception {
            config.setWarehouse(Files.createDirectories(temp.resolve("warehouse")).toString());
            config.setDiskTmpDir(Files.createDirectories(temp.resolve("spill")).toString());
            config.setDatabase("default");
            config.setBatchAccumulationSize(0);
            config.setCommitIntervalMs(0);
            config.setEnableAsyncCommit(false);
            config.setWriteBufferSize(8);
            config.setEnableMetrics(enabled);
            Log log =
                    mock(
                            Log.class,
                            invocation -> {
                                if (invocation.getArguments().length > 0)
                                    taskLines.add(
                                            String.valueOf(
                                                    invocation.getArgument(0, Object.class)));
                                return null;
                            });
            KVMap<Object> kv = mock(KVMap.class);
            Map<String, Object> values = new ConcurrentHashMap<>();
            when(kv.get(anyString())).thenAnswer(i -> values.get(i.getArgument(0)));
            when(kv.putIfAbsent(anyString(), any()))
                    .thenAnswer(i -> values.putIfAbsent(i.getArgument(0), i.getArgument(1)));
            doAnswer(i -> values.put(i.getArgument(0), i.getArgument(1)))
                    .when(kv)
                    .put(anyString(), any());
            when(context.getStateMap()).thenReturn(kv);
            when(context.getLog()).thenReturn(log);
            List<PaimonMetricsSink> sinks = new ArrayList<>(Arrays.asList(extra));
            sinks.add(events::add);
            service =
                    new PaimonService(config, log, realTime ? System::nanoTime : clock::get, sinks);
            service.setFlushOffsetCallback(callback);
            service.init();
            catalog = field(service, "catalog");
            catalog.createDatabase("default", true);
            writers = field(service, "tableWriteContexts");
            stop = field(service, "stopController");
            metrics = field(service, "metrics");
        }

        TapTable create(String name, String bucket, boolean partitioned, boolean pk)
                throws Exception {
            return create(name, bucket, partitioned, pk, false);
        }

        TapTable create(
                String name, String bucket, boolean partitioned, boolean pk, boolean writeOnly)
                throws Exception {
            Schema.Builder schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("pt", DataTypes.INT())
                            .option("bucket", bucket)
                            .option("write-buffer-size", "8mb");
            if (writeOnly) schema.option("write-only", "true");
            if (!pk && Integer.parseInt(bucket) > 0) schema.option("bucket-key", "id");
            TapField id = new TapField("id", "int");
            if (pk) {
                schema.primaryKey("id");
                id.primaryKeyPos(1);
            } else {
                schema.option("ignore-delete", "true").option("ignore-update-before", "true");
            }
            if (partitioned) schema.partitionKeys("pt");
            catalog.createTable(Identifier.create("default", name), schema.build(), false);
            return new TapTable(name).add(id).add(new TapField("pt", "int"));
        }

        PaimonTableWriteContext writer(TapTable table) {
            return writers.get("default." + table.getName());
        }

        void write(TapTable t, TapRecordEvent event, boolean cdc) throws Exception {
            event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, cdc ? "CDC" : "INITIAL_SYNC");
            event.addInfo("nodeIds", List.of("source"));
            service.writeRecords(List.of(event), t, context);
        }

        void insert(TapTable t, int id, boolean cdc) throws Exception {
            write(
                    t,
                    new TapInsertRecordEvent()
                            .init()
                            .table(t.getName())
                            .after(Map.of("id", id, "pt", 1)),
                    cdc);
        }

        List<PaimonMetricEvent> events(EventType type) {
            return events.stream()
                    .filter(e -> e.type == type)
                    .collect(java.util.stream.Collectors.toList());
        }

        PaimonMetricEvent first(EventType type) throws Exception {
            await(() -> !events(type).isEmpty());
            return events(type).get(0);
        }

        void tick() {
            clock.addAndGet(TimeUnit.SECONDS.toNanos(180));
            metrics.notifyEarlierDeadline();
        }

        @Override
        public void close() throws Exception {
            service.close();
        }
    }

    @Test
    void concurrentScrapesSeeOnlyPublishedGaugesDuringRealWrites() throws Exception {
        try (Local f = new Local(temp)) {
            TapTable t = f.create("t", "2", false, true);
            f.insert(t, 1, false);
            var metrics = f.writer(t).metrics();
            assertNotNull(metrics.gauges);
            assertTrue(metrics.gauges.numWriters > 0);
            AtomicBoolean running = new AtomicBoolean(true);
            AtomicLong samples = new AtomicLong();
            var reader =
                    CompletableFuture.runAsync(
                            () -> {
                                while (running.get()) {
                                    for (RegisteredMetricEntry entry :
                                            f.metrics.registry.snapshotActiveMetrics().live) {
                                        ReadOnlyMetric h = entry.metric();
                                        assertFalse(h instanceof org.apache.paimon.metrics.Metric);
                                        if (h instanceof ReadOnlyGauge)
                                            ((ReadOnlyGauge) h).getDoubleValue();
                                        if (h instanceof ReadOnlyHistogram)
                                            ((ReadOnlyHistogram) h).snapshot();
                                        if (h instanceof ReadOnlyCounter)
                                            ((ReadOnlyCounter) h).getCount();
                                    }
                                    samples.incrementAndGet();
                                }
                            });
            try {
                await(() -> samples.get() > 0);
                for (int i = 2; i < 52; i++) f.insert(t, i, false);
                assertEquals(1, metrics.gauges.sampleSequence);
                f.clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
                f.service.afterInitialSync(f.context, t);
                assertEquals(2, metrics.gauges.sampleSequence);
                assertTrue(metrics.scope.kernelCommitReportSeq.get() > 0);
                assertEquals(0, f.metrics.stats.metricsInternalErrors.get());
            } finally {
                running.set(false);
                reader.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void disabledHasNoCoordinatorRegistryOrWorker() throws Exception {
        try (Local f = new Local(temp, false, ignored -> {})) {
            TapTable t = f.create("t", "2", false, true);
            f.insert(t, 1, true);
            assertNull(f.metrics);
            assertNull(f.writer(t).metrics());
            assertTrue(
                    Thread.getAllStackTraces().keySet().stream()
                            .noneMatch(
                                    t1 ->
                                            t1.getName()
                                                    .equals(
                                                            "metricsControlThread-"
                                                                    + f.stop.owner()
                                                                            .substring(0, 8))));
            assertTrue(f.events.isEmpty());
        }
    }

    @Test
    void ddlSuccessUnregistersAndDrainFailureKeepsInstalledGeneration() throws Exception {
        Local f = new Local(temp);
        try {
            TapTable t = f.create("t", "2", false, true);
            f.insert(t, 1, false);
            var old = f.writer(t).metrics();
            f.service.dropTable("t");
            assertFalse(old.installed());
            assertTrue(
                    f.metrics.registry.snapshotActiveMetrics().live.stream()
                            .noneMatch(e -> e.scope().equals(old.scope.id)));
            t = f.create("t", "2", false, true);
            f.insert(t, 2, false);
            var current = f.writer(t);
            assertNotEquals(old.scope.id, current.metrics().scope.id);
            var broken = spy(current);
            doThrow(new IllegalStateException("drain")).when(broken).commit();
            f.writers.put("default.t", broken);
            try {
                assertThrows(IllegalStateException.class, () -> f.service.dropTable("t"));
                assertTrue(current.metrics().installed());
                assertTrue(
                        f.metrics.registry.snapshotActiveMetrics().live.stream()
                                .anyMatch(e -> e.scope().equals(current.metrics().scope.id)));
            } finally {
                f.writers.put("default.t", current);
            }
        } finally {
            try {
                f.close();
            } catch (IllegalStateException expected) {
                assertEquals("drain", expected.getMessage());
            }
        }
    }

    @Test
    void preInstallFreezeCannotActivateOrLeakBoundScope() throws Exception {
        try (Local f = new Local(temp)) {
            f.create("t", "2", false, true);
            FileStoreTable table =
                    (FileStoreTable) f.catalog.getTable(Identifier.create("default", "t"));
            PaimonStopController stop = new PaimonStopController("construction", 10, 1, 1);
            var metrics =
                    new PaimonMetricsCoordinator(
                            PaimonMetricsConfig.from(f.config),
                            "ab1234567890",
                            stop,
                            new PaimonMicroBatchCoordinator(1, 1),
                            null,
                            System::nanoTime,
                            List.of());
            stop.onTerminal(metrics::onTerminalFreezeRequested);
            metrics.start();
            try (var context = create(table, metrics)) {
                assertNotNull(context.metrics());
                stop.complete(null);
                context.metrics().install();
                assertFalse(context.metrics().installed());
                assertEquals(0, metrics.stats.totalTablesOpened.get());
            } finally {
                stop.complete(null);
                metrics.onResourcesClosed();
            }
            AtomicReference<?> state = field(metrics, "state");
            await(() -> state.get() == PaimonMetricsCoordinator.State.RESOURCES_CLOSED);
            assertTrue(metrics.registry.snapshotActiveMetrics().live.isEmpty());
            assertTrue(((Map<?, ?>) field(metrics.registry, "scopes")).isEmpty());
        }
    }

    private static PaimonTableWriteContext create(
            FileStoreTable table, PaimonMetricsCoordinator metrics) throws Exception {
        return PaimonTableWriteContextFactory.create(
                "default.t",
                "t",
                table,
                "metrics",
                null,
                0,
                PaimonTableWriteContext.CommitStateStore.NOOP,
                DefaultPaimonBucketWriterRuntimeFactory.INSTANCE,
                PaimonWriteSemanticContractResolver.resolve("default.t", table),
                PaimonStopResources.Scope.standalone("default.t"),
                metrics);
    }

    @Test
    void partialNativeRegistrationAndAttachmentFailureReleaseScopes() throws Exception {
        try (Local f = new Local(temp)) {
            f.create("t", "2", false, true);
            FileStoreTable table =
                    spy((FileStoreTable) f.catalog.getTable(Identifier.create("default", "t")));
            StreamWriteBuilder builder =
                    spy(table.newStreamWriteBuilder().withCommitUser("metrics"));
            doReturn(builder).when(table).newStreamWriteBuilder();
            doReturn(builder).when(builder).withCommitUser("metrics");
            var failure = new IllegalStateException("allocate committer");
            doThrow(failure).when(builder).newCommit();
            assertSame(
                    failure,
                    assertThrows(IllegalStateException.class, () -> create(table, f.metrics)));
            assertEquals(1, ((Map<?, ?>) field(f.metrics.registry, "scopes")).size());
            doCallRealMethod().when(builder).newCommit();
            var writer = spy((TableWriteImpl<?>) builder.newWrite());
            doAnswer(
                            i -> {
                                MetricRegistry registry = i.getArgument(0);
                                registry.createTableMetricGroup("writerBuffer", "x")
                                        .counter("test");
                                throw new AssertionError("attach");
                            })
                    .when(writer)
                    .withMetricRegistry(any());
            doReturn(writer).when(builder).newWrite();
            try (var context = create(table, f.metrics)) {
                context.metrics().install();
                assertFalse(context.metrics().installed());
                assertEquals(1, f.metrics.stats.metricsInternalErrors.get());
                assertEquals(1, ((Map<?, ?>) field(f.metrics.registry, "scopes")).size());
            }
        }
    }

    @Test
    void warehouseIdentityPreservesPaimonFileNamesAndNormalizesSeparators() {
        var c = new PaimonConfig();
        var conf = new Configuration(false);
        var options = new Options();
        java.util.function.Function<String, String> hash =
                path -> {
                    c.setWarehouse(path);
                    return WarehouseIdentity.hash(c, options, conf);
                };
        for (String base : List.of("file:///tmp/wh", "s3a://bucket/wh")) {
            assertNotEquals(hash.apply(base + "#A"), hash.apply(base + "#B"));
            assertNotEquals(hash.apply(base + "%"), hash.apply(base + "%25"));
            assertNotEquals(hash.apply(base + " space"), hash.apply(base + "%20space"));
            assertEquals(hash.apply(base), hash.apply(base + "//"));
            assertEquals(hash.apply(base + "/child"), hash.apply(base + "/x/../child"));
        }
        assertNotEquals(hash.apply("file:///tmp/wh?token=A"), hash.apply("file:///tmp/wh?token=B"));
        assertNotEquals(hash.apply("s3a://bucket/wh?A"), hash.apply("s3a://bucket/wh?B"));
        assertEquals(
                hash.apply("s3a://bucket/wh#A"),
                hash.apply("s3a://user:pwd@bucket/wh?token=ignored#A"));
    }

    @Test
    void warehouseIdentityUsesFinalRouteWithoutCredentials() {
        var c = new PaimonConfig();
        c.setWarehouse("s3a://bucket/path");
        c.setS3Endpoint("https://one");
        Configuration conf = new Configuration(false);
        Options options = new Options();
        String base = WarehouseIdentity.hash(c, options, conf);
        assertTrue(base.matches("[0-9a-f]{12}"));
        conf.set("fs.s3a.endpoint", "two");
        String global = WarehouseIdentity.hash(c, options, conf);
        assertNotEquals(base, global);
        conf.set("fs.s3a.bucket.bucket.endpoint", "three");
        String bucket = WarehouseIdentity.hash(c, options, conf);
        assertNotEquals(global, bucket);
        conf.set(
                "fs.s3a.bucket.bucket.accesspoint.arn",
                "arn:aws:s3:us-east-1:111111111111:accesspoint/one");
        String arn = WarehouseIdentity.hash(c, options, conf);
        assertNotEquals(bucket, arn);
        conf.set("fs.s3a.bucket.bucket.endpoint", "four");
        conf.set("fs.s3a.secret.key", "ignored");
        c.setWarehouse("s3a://user:pwd@bucket/path?token=ignored");
        assertEquals(arn, WarehouseIdentity.hash(c, options, conf));
    }

    @Test
    void warehouseIdentityNormalizesSubpathSlashesSslOptionsAndMalformedInputs() {
        // 1. Subpath trailing slash normalization across s3a, s3, oss.
        var c = spy(new PaimonConfig());
        var conf = new Configuration(false);
        var options = new Options();
        c.setWarehouse("s3a://bucket/path");
        c.setS3Endpoint("https://gw.corp/s3");
        String s3aNoSlash = WarehouseIdentity.hash(c, options, conf);
        c.setS3Endpoint("https://gw.corp/s3/");
        assertEquals(s3aNoSlash, WarehouseIdentity.hash(c, options, conf));
        c.setS3Endpoint("https://gw.corp/s3///");
        assertEquals(s3aNoSlash, WarehouseIdentity.hash(c, options, conf));

        // 2. Native s3 SSL options and endpoint fallback.
        doReturn("s3://bucket/path").when(c).getFullWarehousePath();
        var s3OptsDefault = new Options();
        s3OptsDefault.setString("s3.endpoint", "minio.local:9000");
        String s3HttpsImplicit = WarehouseIdentity.hash(c, s3OptsDefault, conf);
        var s3OptsHttps = new Options();
        s3OptsHttps.setString("s3.endpoint", "https://minio.local:9000/");
        assertEquals(s3HttpsImplicit, WarehouseIdentity.hash(c, s3OptsHttps, conf));

        var s3OptsHttpFlag = new Options();
        s3OptsHttpFlag.setString("s3.endpoint", "minio.local:9000");
        s3OptsHttpFlag.setString("s3.ssl-enabled", "false");
        String s3Http = WarehouseIdentity.hash(c, s3OptsHttpFlag, conf);
        assertNotEquals(s3HttpsImplicit, s3Http);
        var s3OptsHttpExplicit = new Options();
        s3OptsHttpExplicit.setString("s3.endpoint", "http://minio.local:9000");
        assertEquals(s3Http, WarehouseIdentity.hash(c, s3OptsHttpExplicit, conf));

        var s3OptsDotFlag = new Options();
        s3OptsDotFlag.setString("s3.endpoint", "minio.local:9000");
        s3OptsDotFlag.setString("s3.ssl.enabled", "FALSE");
        assertEquals(s3Http, WarehouseIdentity.hash(c, s3OptsDotFlag, conf));

        var s3HadoopFallback = new Configuration(false);
        s3HadoopFallback.set("fs.s3a.endpoint", "minio.local:9000");
        s3HadoopFallback.setBoolean("fs.s3a.connection.ssl.enabled", false);
        assertEquals(s3Http, WarehouseIdentity.hash(c, new Options(), s3HadoopFallback));

        // 3. OSS SSL options via options map and Hadoop Configuration.
        doReturn("oss://bucket/path").when(c).getFullWarehousePath();
        var ossOptsDefault = new Options();
        ossOptsDefault.setString("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        String ossHttps = WarehouseIdentity.hash(c, ossOptsDefault, conf);
        var ossOptsExplicitHttps = new Options();
        ossOptsExplicitHttps.setString("fs.oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com/");
        assertEquals(ossHttps, WarehouseIdentity.hash(c, ossOptsExplicitHttps, conf));

        var ossOptsNoSsl = new Options();
        ossOptsNoSsl.setString("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        ossOptsNoSsl.setString("fs.oss.connection.ssl.enabled", "false");
        String ossHttp = WarehouseIdentity.hash(c, ossOptsNoSsl, conf);
        assertNotEquals(ossHttps, ossHttp);
        var ossOptsExplicitHttp = new Options();
        ossOptsExplicitHttp.setString("fs.oss.endpoint", "http://oss-cn-hangzhou.aliyuncs.com");
        assertEquals(ossHttp, WarehouseIdentity.hash(c, ossOptsExplicitHttp, conf));

        var ossHadoopNoSsl = new Configuration(false);
        ossHadoopNoSsl.setBoolean("fs.oss.connection.ssl.enabled", false);
        assertEquals(ossHttp, WarehouseIdentity.hash(c, ossOptsDefault, ossHadoopNoSsl));

        // 4. Malformed / non-URI endpoints: spaces, comma-separated, unbracketed IPv6, credentials.
        doReturn("s3a://bucket/path").when(c).getFullWarehousePath();
        var blankConf = new Configuration(false);
        c.setS3Endpoint("http://minio host:9000/s3");
        String spaceBase = WarehouseIdentity.hash(c, new Options(), blankConf);
        assertTrue(spaceBase.matches("[0-9a-f]{12}"));
        c.setS3Endpoint("http://minio host:9000/s3/");
        assertEquals(spaceBase, WarehouseIdentity.hash(c, new Options(), blankConf));
        c.setS3Endpoint("http://user:secret@minio host:9000/s3/?secret_key=topsecret");
        assertEquals(spaceBase, WarehouseIdentity.hash(c, new Options(), blankConf));
        c.setS3Endpoint("http://minio host:9001/s3");
        assertNotEquals(spaceBase, WarehouseIdentity.hash(c, new Options(), blankConf));

        c.setS3Endpoint("host1:9000,host2:9000");
        String multi = WarehouseIdentity.hash(c, new Options(), blankConf);
        assertTrue(multi.matches("[0-9a-f]{12}"));
        c.setS3Endpoint("host1:9000,host3:9000");
        assertNotEquals(multi, WarehouseIdentity.hash(c, new Options(), blankConf));

        c.setS3Endpoint("u1:p1@host1:9000, u2:p2@host2:9000");
        String multiSpacedCreds = WarehouseIdentity.hash(c, new Options(), blankConf);
        assertTrue(multiSpacedCreds.matches("[0-9a-f]{12}"));
        c.setS3Endpoint("host1:9000, host2:9000");
        assertEquals(multiSpacedCreds, WarehouseIdentity.hash(c, new Options(), blankConf));

        c.setS3Endpoint("::1:9000");
        String ipv6Https = WarehouseIdentity.hash(c, new Options(), blankConf);
        assertTrue(ipv6Https.matches("[0-9a-f]{12}"));
        var ipv6HttpConf = new Configuration(false);
        ipv6HttpConf.setBoolean("fs.s3a.connection.ssl.enabled", false);
        String ipv6Http = WarehouseIdentity.hash(c, new Options(), ipv6HttpConf);
        assertTrue(ipv6Http.matches("[0-9a-f]{12}"));
        assertNotEquals(ipv6Https, ipv6Http);

        // 5. Outer warehouse URI null-scheme guard and malformed fallback.
        doReturn("file:///tmp/wh").when(c).getFullWarehousePath();
        String fileHash = WarehouseIdentity.hash(c, new Options(), blankConf);
        doReturn("/tmp/wh").when(c).getFullWarehousePath();
        assertEquals(fileHash, WarehouseIdentity.hash(c, new Options(), blankConf));

        doReturn("s3a://user:secret@bad host:9000/wh?secret_key=aaa&k=1")
                .when(c)
                .getFullWarehousePath();
        String fallbackA = WarehouseIdentity.hash(c, new Options(), blankConf);
        assertTrue(fallbackA.matches("[0-9a-f]{12}"));
        doReturn("s3a://other:pwd@bad host:9000/wh?secret_key=bbb&k=1")
                .when(c)
                .getFullWarehousePath();
        assertEquals(fallbackA, WarehouseIdentity.hash(c, new Options(), blankConf));
        doReturn("s3a://bad host:9000/wh2?k=1").when(c).getFullWarehousePath();
        assertNotEquals(fallbackA, WarehouseIdentity.hash(c, new Options(), blankConf));
    }
}
