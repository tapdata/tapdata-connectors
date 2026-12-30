package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.metrics.RecordingPrometheusSink.SeriesKey;
import io.tapdata.connector.paimon.service.PaimonService;
import io.tapdata.entity.event.dml.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.BucketMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Collectors;

class PaimonMetricsBucketModeIntegrationTest {
    @TempDir Path temp;

    @ParameterizedTest
    @CsvSource({
        "HASH_FIXED,2,true,false,false",
        "HASH_FIXED,2,false,false,false",
        "HASH_DYNAMIC,-1,true,false,false",
        "KEY_DYNAMIC,-1,true,true,false",
        "BUCKET_UNAWARE,-1,false,false,false",
        "POSTPONE_MODE,-2,true,true,false",
        "HASH_FIXED,2,true,false,true"
    })
    void tableModes(
            BucketMode mode, String bucket, boolean pk, boolean partitioned, boolean writeOnly)
            throws Exception {
        var sink = new RecordingPrometheusSink();
        try (Local f = new Local(temp, true, x -> {}, false, sink)) {
            var t = f.create("route", bucket, partitioned, pk, writeOnly);
            f.insert(t, 1, true);
            var table = f.writer(t).metrics();
            assertEquals(mode, table.capabilities.bucketMode);
            boolean online =
                    !writeOnly
                            && mode != BucketMode.BUCKET_UNAWARE
                            && mode != BucketMode.POSTPONE_MODE;
            assertEquals(online, table.capabilities.onlineCompaction);
            assertEquals(pk && online, table.capabilities.level0Supported);
            var expected = f.metrics.registry.snapshotActiveMetrics();
            sink.awaitRegistered(expected);
            sink.verifyContract(expected);
            var names =
                    sink.snapshot().keySet().stream().map(k -> k.name).collect(Collectors.toSet());
            assertEquals(online, names.contains("paimon_connector_compaction_tasks_running"));
            assertEquals(
                    pk && online, names.contains("paimon_connector_compaction_level0_files_max"));
            assertEquals(17 + (online ? 8 : 0) + (pk && online ? 2 : 0), names.size());
            var emitted = (ReadOnlyCounter) sink.metric("write_emitted_rows_total");
            assertEquals(1, emitted.getCount());
            if (!pk) {
                f.write(
                        t,
                        new TapDeleteRecordEvent()
                                .init()
                                .table("route")
                                .before(Map.of("id", 1, "pt", 1)),
                        true);
                assertEquals(2, emitted.getCount());
                var scan =
                        f.catalog
                                .getTable(Identifier.create("default", "route"))
                                .newReadBuilder()
                                .newScan();
                assertEquals(1, scan.plan().splits().stream().mapToLong(s -> s.rowCount()).sum());
            }
            assertEquals(0, f.metrics.stats.metricsInternalErrors.get());
        }
        await(() -> sink.closed);
        assertTrue(sink.snapshot().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"afterOnly", "withBefore", "changedKey"})
    void m25ExportedKeyDynamicRows(String path) throws Exception {
        var sink = new RecordingPrometheusSink();
        try (Local f = new Local(temp, true, x -> {}, false, sink)) {
            boolean change = path.equals("changedKey");
            f.config.setEnablePrimaryKeyUpdate(change);
            var t = f.create("keys", "-1", true, true);
            f.insert(t, 1, true);
            var event =
                    new TapUpdateRecordEvent()
                            .init()
                            .table("keys")
                            .after(Map.of("id", change ? 2 : 1, "pt", 2));
            if (!path.equals("afterOnly")) event.before(Map.of("id", 1, "pt", 1));
            f.write(t, event, true);
            sink.awaitRegistered(f.metrics.registry.snapshotActiveMetrics());
            assertEquals(
                    path.equals("withBefore") ? 4 : 3,
                    ((ReadOnlyCounter) sink.metric("write_emitted_rows_total")).getCount());
        }
    }

    @Test
    void commitHistogramRemainsMonotonicWhileDdlCloseIsQueued() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sink =
                new RecordingPrometheusSink() {
                    @Override
                    public void onMetricGroupClosed(MetricScopeId id, String group) {
                        entered.countDown();
                        try {
                            release.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException failure) {
                            throw new AssertionError(failure);
                        }
                        super.onMetricGroupClosed(id, group);
                    }
                };
        try (Local f = new Local(temp, true, x -> {}, false, sink)) {
            var t = f.create("latency", "2", false, true);
            f.insert(t, 1, true);
            sink.awaitRegistered(f.metrics.registry.snapshotActiveMetrics());
            var handle = (ReadOnlyHistogram) sink.metric("commit_duration_seconds");
            var before = handle.snapshot();
            assertTrue(before.count() > 0);
            try {
                f.service.dropTable("latency");
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertSame(handle, sink.metric("commit_duration_seconds"));
                assertEquals(before.count(), handle.snapshot().count());
                assertEquals(before.sumSeconds(), handle.snapshot().sumSeconds());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void m14DdlRecreateSurvivesLateOldScopeRemoval() throws Exception {
        var sink = new RecordingPrometheusSink();
        try (Local f = new Local(temp, true, x -> {}, false, sink)) {
            var t = f.create("rebuild", "2", false, true);
            f.insert(t, 1, true);
            var old = f.writer(t).metrics().scope.id;
            f.service.dropTable("rebuild");
            t = f.create("rebuild", "2", false, true);
            f.insert(t, 2, true);
            var current = f.writer(t).metrics().scope.id;
            assertNotEquals(current, old);
            var expected = f.metrics.registry.snapshotActiveMetrics();
            sink.awaitRegistered(expected);
            sink.onMetricGroupClosed(old, "connectorWrite");
            sink.onMetricGroupClosed(old, "commit");
            sink.verifyContract(expected);
        }
    }

    @Test
    void m03m15CountersNeverPublishFailedFilesOrUnavailablePreemptions() throws Exception {
        var sink = new RecordingPrometheusSink();
        try (var f = new CommitMetricsPolicyTest.Fixture(false, sink)) {
            f.direct(1, 1, false, false);
            f.ctx.commit();
            sink.awaitRegistered(f.c.registry.snapshotActiveMetrics());
            var files = (ReadOnlyCounter) sink.metric("commit_files_added_total");
            var preempts = (ReadOnlyCounter) sink.metric("writer_buffer_preempts_total");
            assertEquals(1, files.getCount());
            doAnswer(
                            i -> {
                                f.report(2, 1, true, false);
                                throw new IllegalStateException();
                            })
                    .when(f.committer)
                    .commit(anyLong(), anyList());
            f.ctx.commit();
            assertEquals(1, files.getCount());
            AtomicLong count = new AtomicLong();
            f.table
                    .scope
                    .createMetricGroup("writerBuffer", Map.of())
                    .gauge("bufferPreemptCount", count::get);
            for (long value : new long[] {18, -1, 19}) {
                count.set(value);
                f.clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
                f.table.recordBatch(true, 1, 0, 0, 1, 1);
                assertEquals(value == 19 ? 1 : 0, preempts.getCount());
            }
        }
    }

    @Test
    void contractRejectsWrongNamesTypesAndMissingLabelsEvenWhenRegistryAgrees() {
        var config = PaimonMetricsConfig.from(new PaimonConfig());
        for (String defect : List.of("name", "type", "label")) {
            var registry =
                    new PaimonMetricsRegistry(
                            "owner", "012345abcdef", config, new ServiceLifetimeStats(0));
            var scope = registry.openTable("db.t");
            scope.export(
                    "connectorWrite",
                    defect.equals("name") ? "write_rows_total" : "write_records_total",
                    defect.equals("label")
                            ? Map.of("bucket_mode", "HASH_FIXED")
                            : Map.of("bucket_mode", "HASH_FIXED", "operation", "insert"),
                    defect.equals("type")
                            ? PaimonMetricsRegistry.gauge(() -> 0)
                            : (ReadOnlyCounter) () -> 0);
            var expected = registry.snapshotActiveMetrics();
            assertEquals(1, expected.live.size());
            var sink = new RecordingPrometheusSink();
            sink.onReconcile(expected.snapshotVersion, expected.live);
            assertThrows(AssertionError.class, () -> sink.verifyContract(expected), defect);
            registry.close();
        }
    }

    @Test
    void m17m24AtomicScrapeAndMonotonicCountsThroughSpi() throws Exception {
        var sink = new RecordingPrometheusSink();
        try (Local f = new Local(temp, true, x -> {}, false, sink)) {
            var t = f.create("snap", "2", false, true);
            f.insert(t, 1, false);
            var table = f.writer(t).metrics();
            sink.awaitRegistered(f.metrics.registry.snapshotActiveMetrics());
            var counter = (ReadOnlyCounter) sink.metric("write_emitted_rows_total");
            var h = (ReadOnlyHistogram) sink.metric("write_batch_duration_seconds");
            var before = h.snapshot();
            var worker =
                    CompletableFuture.runAsync(
                            () -> {
                                for (int i = 0; i < 10000; i++)
                                    table.recordBatch(true, 1, 0, 0, 1, 10);
                            });
            long count = 0, rows = 0;
            do {
                var snap = h.snapshot();
                long[] buckets = snap.cumulativeBucketCounts();
                assertEquals(16, buckets.length);
                assertEquals(snap.count(), buckets[15]);
                for (int i = 1; i < 16; i++) assertTrue(buckets[i] >= buckets[i - 1]);
                buckets[15] = -1;
                assertEquals(snap.count(), snap.cumulativeBucketCounts()[15]);
                assertTrue(snap.count() >= count);
                count = snap.count();
                long next = counter.getCount();
                assertTrue(next >= rows);
                rows = next;
            } while (!worker.isDone());
            worker.get();
            assertEquals(before.count() + 10000, h.snapshot().count());
            assertEquals(before.sumSeconds() + 100, h.snapshot().sumSeconds(), 1e-7);
            assertEquals(10001, counter.getCount());
            assertEquals(10, h.snapshot().windowP95Millis());
        }
    }

    @Test
    void m18SameWarehouseTwoServicesUseStableTaskScope() throws Exception {
        Map<SeriesKey, RegisteredMetricEntry> global = new HashMap<>();
        var a = new RecordingPrometheusSink("left", global);
        var b = new RecordingPrometheusSink("right", global);
        try (Local first = new Local(temp, true, x -> {}, false, a);
                Local second = new Local(temp, true, x -> {}, false, b)) {
            var cap = new TableMetricCapabilities(BucketMode.HASH_FIXED, true, false, 5);
            for (Local f : List.of(first, second)) {
                var table = f.metrics.openTable("default.same", cap);
                table.bound();
                table.install();
            }
            int n = first.metrics.registry.snapshotActiveMetrics().live.size();
            await(() -> a.snapshot().size() == n * 2);
            assertEquals(
                    1,
                    a.snapshot().keySet().stream()
                            .map(k -> k.labels.get("warehouse"))
                            .distinct()
                            .count());
            first.close();
            await(() -> a.closed);
            b.verifyContract(second.metrics.registry.snapshotActiveMetrics());
            assertTrue(
                    b.snapshot().keySet().stream()
                            .allMatch(k -> "right".equals(k.labels.get("task_scope"))));
        }
        await(() -> b.closed);
        assertTrue(a.snapshot().isEmpty());
    }

    private SeriesKey key(String path, String endpoint, Map<String, String> properties)
            throws Exception {
        var config = spy(new PaimonConfig());
        config.setStorageType(path.startsWith("oss:") ? "oss" : "s3");
        config.setWarehouse(path);
        // Exercise the native S3 route even if the optional FileIO is absent on this classpath.
        if (path.startsWith("s3://")) doReturn(path).when(config).getFullWarehousePath();
        config.setDiskTmpDir(temp.resolve("buffer").toString());
        config.setS3Endpoint(endpoint);
        List<LinkedHashMap<String, String>> overrides = new ArrayList<>();
        properties.forEach(
                (k, v) -> overrides.add(new LinkedHashMap<>(Map.of("propKey", k, "propValue", v))));
        config.setS3Properties(overrides);
        PaimonService service = new PaimonService(config, null);
        var build = PaimonService.class.getDeclaredMethod("buildHadoopConfiguration");
        build.setAccessible(true);
        Configuration conf = (Configuration) build.invoke(service);
        Options options = new Options();
        options.setString(path.startsWith("oss:") ? "fs.oss.endpoint" : "s3.endpoint", endpoint);
        String hash = WarehouseIdentity.hash(config, options, conf);
        var registry =
                new PaimonMetricsRegistry(
                        "owner",
                        hash,
                        PaimonMetricsConfig.from(config),
                        new ServiceLifetimeStats(0));
        PaimonMetricsDispatcherTest.register(registry.openTable("db.t"));
        var sink = new RecordingPrometheusSink();
        sink.onReconcile(1, registry.snapshotActiveMetrics().live);
        return sink.snapshot().keySet().iterator().next();
    }

    @Test
    void m18EffectiveFileIoTargetsViaActualHadoopOverrides() throws Exception {
        for (String scheme : List.of("s3", "s3a", "oss")) {
            String path = scheme + "://bucket/path";
            assertNotEquals(key(path, "one", Map.of()), key(path, "two", Map.of()));
            assertNotEquals(key(path, "one", Map.of()), key(path + "2", "one", Map.of()));
        }
        String path = "s3a://bucket/path",
                global = "fs.s3a.endpoint",
                bucket = "fs.s3a.bucket.bucket.endpoint",
                arn = "fs.s3a.bucket.bucket.accesspoint.arn";
        String ap = "arn:aws:s3:us-east-1:111111111111:accesspoint/";
        var base = key(path, "one", Map.of());
        var overridden = key(path, "one", Map.of(global, "two"));
        var local = key(path, "one", Map.of(global, "two", bucket, "three"));
        var access = key(path, "one", Map.of(bucket, "three", arn, ap + "one"));
        assertEquals(
                5,
                Set.of(base, overridden, local, access, key(path, "one", Map.of(arn, ap + "two")))
                        .size());
        assertEquals(access, key(path, "four", Map.of(bucket, "five", arn, ap + "one")));
        assertEquals(local, key(path, "four", Map.of(bucket, "three")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"overflow", "register", "close"})
    void m23IdleRecoveryAndFinalBarrier(String mode) throws Exception {
        var config = PaimonMetricsConfig.from(new PaimonConfig());
        var stats = new ServiceLifetimeStats(0);
        var registry = new PaimonMetricsRegistry("owner", "012345abcdef", config, stats);
        CountDownLatch blocked = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        var sink =
                new RecordingPrometheusSink() {
                    public void onEvent(PaimonMetricEvent event) {
                        blocked.countDown();
                        try {
                            release.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }

                    public void onMetricRegistered(
                            MetricScopeId id, PaimonMetricDescriptor d, ReadOnlyMetric metric) {
                        if (mode.equals("register") && calls.get() == 0) throw new AssertionError();
                        super.onMetricRegistered(id, d, metric);
                    }

                    public void onMetricGroupClosed(MetricScopeId id, String group) {
                        if (mode.equals("close")) throw new AssertionError();
                        super.onMetricGroupClosed(id, group);
                    }

                    public void onReconcile(long v, List<RegisteredMetricEntry> live) {
                        if (calls.incrementAndGet() == 1) throw new IllegalStateException();
                        super.onReconcile(v, live);
                    }
                };
        var output =
                new PaimonMetricsDispatcher(
                        config,
                        stats,
                        null,
                        registry::snapshotActiveMetrics,
                        List.of(sink),
                        NoopMetricsSink.INSTANCE,
                        100,
                        5);
        registry.bind(output);
        try {
            var event = LogMetricsSinkTest.event(EventType.WRITE_HEARTBEAT, "INFO", Map.of());
            if (mode.equals("overflow")) {
                output.publish(event);
                assertTrue(blocked.await(3, TimeUnit.SECONDS));
            }
            var scope = registry.openTable("db.t");
            PaimonMetricsDispatcherTest.register(scope);
            if (mode.equals("overflow")) for (int i = 0; i < 1023; i++) output.publish(event);
            if (mode.equals("close")) await(() -> sink.snapshot().size() == 1);
            if (!mode.equals("register")) scope.close();
            release.countDown();
            await(() -> sink.version == registry.snapshotActiveMetrics().snapshotVersion);
            sink.verifyContract(registry.snapshotActiveMetrics());
            assertEquals(2, calls.get());
            assertEquals(mode.equals("overflow") ? 1 : 0, stats.lifecycleDispatchOverflows.get());
            assertEquals(mode.equals("overflow") ? 1 : 2, stats.sinkFailures.get());
        } finally {
            release.countDown();
            registry.close();
            output.close();
        }
        await(() -> sink.closed);
        assertTrue(sink.snapshot().isEmpty());
        assertEquals(3, calls.get());
    }
}
