package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricType.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Test-only Pull adapter. Scope IDs are ownership metadata, never part of a series key. */
class RecordingPrometheusSink implements PaimonMetricsSink {
    static final class SeriesKey {
        final String name;
        final SortedMap<String, String> labels;

        SeriesKey(PaimonMetricDescriptor descriptor, String taskScope) {
            name = descriptor.name();
            TreeMap<String, String> sorted = new TreeMap<>(descriptor.labels());
            if (taskScope != null) sorted.put("task_scope", taskScope);
            labels = Collections.unmodifiableSortedMap(sorted);
        }

        public int hashCode() {
            return Objects.hash(name, labels);
        }

        public boolean equals(Object other) {
            if (!(other instanceof SeriesKey)) return false;
            SeriesKey that = (SeriesKey) other;
            return name.equals(that.name) && labels.equals(that.labels);
        }

        public String toString() {
            return name + labels;
        }
    }

    private final String taskScope;
    private final Map<SeriesKey, RegisteredMetricEntry> series;
    private final Set<MetricScopeId> owners = new HashSet<>();
    final AtomicInteger reconciles = new AtomicInteger();
    volatile boolean closed;
    volatile long version;

    RecordingPrometheusSink() {
        this(null, new HashMap<>());
    }

    RecordingPrometheusSink(String scope, Map<SeriesKey, RegisteredMetricEntry> series) {
        this.taskScope = scope;
        this.series = series;
    }

    public void onEvent(PaimonMetricEvent event) {}

    public void onMetricRegistered(
            MetricScopeId id, PaimonMetricDescriptor d, ReadOnlyMetric metric) {
        synchronized (series) {
            owners.add(id);
            series.put(new SeriesKey(d, taskScope), new RegisteredMetricEntry(id, d, metric));
        }
    }

    public void onMetricGroupClosed(MetricScopeId id, String group) {
        synchronized (series) {
            series.values()
                    .removeIf(
                            e -> e.scope().equals(id) && e.descriptor().groupName().equals(group));
        }
    }

    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
        synchronized (series) {
            series.values().removeIf(e -> owners.contains(e.scope()));
            owners.clear();
            for (var e : live) onMetricRegistered(e.scope(), e.descriptor(), e.metric());
            this.version = version;
            reconciles.incrementAndGet();
        }
    }

    public void close() {
        closed = true;
    }

    Map<SeriesKey, RegisteredMetricEntry> snapshot() {
        synchronized (series) {
            return new HashMap<>(series);
        }
    }

    ReadOnlyMetric metric(String suffix) {
        return snapshot().values().stream()
                .filter(e -> e.descriptor().name().equals("paimon_connector_" + suffix))
                .findFirst()
                .orElseThrow()
                .metric();
    }

    void awaitRegistered(PaimonMetricsRegistry.Snapshot expected) throws Exception {
        PaimonMetricsDispatcherTest.await(
                () -> {
                    var live = snapshot();
                    return expected.live.stream()
                            .allMatch(
                                    e -> {
                                        var entry =
                                                live.get(new SeriesKey(e.descriptor(), taskScope));
                                        return entry != null
                                                && entry.scope().equals(e.scope())
                                                && entry.metric() == e.metric();
                                    });
                });
    }

    // Independent V1 series contract from metrics-spi §2.3. V2 scan is reserved.
    private static final class Series {
        final PaimonMetricType type;
        final Set<String> labels;

        Series(PaimonMetricType type, String... labels) {
            this.type = type;
            this.labels = Set.of(labels);
        }
    }

    private static final Series TABLE_GAUGE = new Series(GAUGE, "warehouse", "table");
    private static final Series TABLE_COUNTER = new Series(COUNTER, "warehouse", "table");
    private static final Series TABLE_LATENCY = new Series(HISTOGRAM, "warehouse", "table");
    private static final Series MODE_COUNTER =
            new Series(COUNTER, "warehouse", "table", "bucket_mode");
    private static final Series MODE_GAUGE = new Series(GAUGE, "warehouse", "table", "bucket_mode");
    private static final Map<String, Series> CONTRACT =
            Map.ofEntries(
                    Map.entry(
                            "write_records_total",
                            new Series(COUNTER, "warehouse", "table", "bucket_mode", "operation")),
                    Map.entry("write_emitted_rows_total", MODE_COUNTER),
                    Map.entry("write_batch_duration_seconds", TABLE_LATENCY),
                    Map.entry("microbatch_buffered_records", TABLE_GAUGE),
                    Map.entry("microbatch_accumulated_records", TABLE_GAUGE),
                    Map.entry("offset_callbacks_total", new Series(COUNTER, "warehouse", "result")),
                    Map.entry(
                            "offset_callback_duration_seconds", new Series(HISTOGRAM, "warehouse")),
                    Map.entry("writer_buffer_writers", TABLE_GAUGE),
                    Map.entry("writer_buffer_used_bytes", TABLE_GAUGE),
                    Map.entry("writer_buffer_total_bytes", TABLE_GAUGE),
                    Map.entry("writer_buffer_preempts_total", TABLE_COUNTER),
                    Map.entry(
                            "commits_total",
                            new Series(COUNTER, "warehouse", "table", "trigger", "result")),
                    Map.entry("commit_duration_seconds", TABLE_LATENCY),
                    Map.entry("commit_last_attempts", TABLE_GAUGE),
                    Map.entry("commit_files_added_total", TABLE_COUNTER),
                    Map.entry("commit_files_deleted_total", TABLE_COUNTER),
                    Map.entry("compaction_tasks_total", MODE_COUNTER),
                    Map.entry("compaction_tasks_completed_total", MODE_COUNTER),
                    Map.entry("compaction_tasks_waiting", MODE_GAUGE),
                    Map.entry("compaction_tasks_running", MODE_GAUGE),
                    Map.entry(
                            "compaction_duration_seconds",
                            new Series(HISTOGRAM, "warehouse", "table", "bucket_mode")),
                    Map.entry("compaction_input_bytes_total", MODE_COUNTER),
                    Map.entry("compaction_output_bytes_total", MODE_COUNTER),
                    Map.entry("compaction_level0_files_max", TABLE_GAUGE),
                    Map.entry("compaction_thread_busy_ratio", TABLE_GAUGE),
                    Map.entry("compaction_max_total_file_bytes", TABLE_GAUGE),
                    Map.entry(
                            "alerts_total",
                            new Series(COUNTER, "warehouse", "table", "alert_code", "severity")));

    void verifyContract(PaimonMetricsRegistry.Snapshot expected) {
        Map<SeriesKey, RegisteredMetricEntry> live = snapshot();
        assertEquals(expected.live.size(), live.size());
        for (var e : expected.live) {
            var d = e.descriptor();
            var key = new SeriesKey(d, taskScope);
            assertTrue(live.containsKey(key), key.toString());
            assertEquals(e.scope(), live.get(key).scope());
            assertSame(e.metric(), live.get(key).metric());
            assertFalse(e.metric() instanceof org.apache.paimon.metrics.Metric);
            assertTrue(d.name().matches("paimon_connector_[a-z][a-z0-9_]*"));
            var contract = CONTRACT.get(d.name().substring("paimon_connector_".length()));
            assertNotNull(contract, d.name());
            var registered = live.get(key);
            assertEquals(contract.type, registered.descriptor().type(), d.name());
            assertEquals(contract.type, registered.metric().type(), d.name());
            assertEquals(contract.labels, registered.descriptor().labels().keySet(), d.name());
            if (contract.labels.contains("table")) {
                assertEquals(e.scope().tableKey(), key.labels.get("table"));
            }
            assertEquals(e.scope().warehouseHash(), key.labels.get("warehouse"));
            if (key.labels.containsKey("result")) {
                Set<String> values =
                        d.name().endsWith("offset_callbacks_total")
                                ? Set.of("success", "failed", "publish_failed")
                                : Set.of("success", "failed");
                assertTrue(values.contains(key.labels.get("result")));
            }
            if (e.metric() instanceof ReadOnlyCounter) assertTrue(d.name().endsWith("_total"));
            if (e.metric() instanceof ReadOnlyHistogram) assertTrue(d.name().endsWith("_seconds"));
        }
    }
}
