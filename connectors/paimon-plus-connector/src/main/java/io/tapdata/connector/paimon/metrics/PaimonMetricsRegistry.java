package io.tapdata.connector.paimon.metrics;

import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.metrics.MetricRegistry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;

/** Registry membership and its version are copied under one leaf lock. Publish after unlocking. */
public final class PaimonMetricsRegistry implements AutoCloseable {
    private final Object lock = new Object();
    private final String owner;
    private final String warehouse;
    private final ServiceLifetimeStats stats;
    private final int budget;
    private final Map<MetricScopeId, TableMetricScope> scopes = new LinkedHashMap<>();
    final TableMetricScope service;
    private long generation;
    private int tracked;
    private long version;
    private boolean closed;
    private volatile PaimonMetricsDispatcher dispatcher;
    private volatile Consumer<Runnable> closeAdmission = Runnable::run;

    PaimonMetricsRegistry(
            String owner,
            String warehouse,
            PaimonMetricsConfig config,
            ServiceLifetimeStats stats) {
        this.owner = owner;
        this.warehouse = warehouse;
        this.stats = stats;
        budget = config.maxTrackedTables;
        service =
                new TableMetricScope(
                        new MetricScopeId(owner, warehouse, MetricScopeId.SERVICE, 0), true);
        scopes.put(service.id, service);
    }

    void bind(PaimonMetricsDispatcher output) {
        bind(output, Runnable::run);
    }

    void bind(PaimonMetricsDispatcher output, Consumer<Runnable> admission) {
        closeAdmission = admission;
        dispatcher = output;
    }

    TableMetricScope openTable(String table) {
        synchronized (lock) {
            MetricScopeId id = new MetricScopeId(owner, warehouse, table, ++generation);
            boolean export = !closed && tracked < budget;
            TableMetricScope scope = new TableMetricScope(id, export);
            if (!closed) {
                if (export) tracked++;
                else stats.tableSeriesBudgetOverflows.incrementAndGet();
                scopes.put(id, scope);
            }
            return scope;
        }
    }

    public static final class Snapshot {
        public final long snapshotVersion;
        public final List<RegisteredMetricEntry> live;

        Snapshot(long version, List<RegisteredMetricEntry> entries) {
            snapshotVersion = version;
            live = Collections.unmodifiableList(entries);
        }
    }

    public Snapshot snapshotActiveMetrics() {
        synchronized (lock) {
            List<RegisteredMetricEntry> live = new ArrayList<>();
            for (TableMetricScope scope : scopes.values()) live.addAll(scope.entries);
            return new Snapshot(version, live);
        }
    }

    static ReadOnlyGauge gauge(DoubleSupplier source) {
        return new ReadOnlyGauge() {
            public double getDoubleValue() {
                return source.getAsDouble();
            }

            public boolean isAvailable() {
                return getDoubleValue() >= 0;
            }
        };
    }

    public final class TableMetricScope implements MetricRegistry, AutoCloseable {
        final MetricScopeId id;
        final AtomicLong kernelCommitReportSeq = new AtomicLong();
        private final Map<String, String> labels;
        private final Map<String, PaimonManagedMetricGroup> groups = new LinkedHashMap<>();
        private final List<RegisteredMetricEntry> entries = new ArrayList<>();
        private final boolean exporting;
        private boolean detached;

        TableMetricScope(MetricScopeId id, boolean exporting) {
            this.id = id;
            this.exporting = exporting;
            Map<String, String> variables = new LinkedHashMap<>();
            variables.put("warehouse", id.warehouseHash());
            if (id.generationId() != 0) variables.put("table", id.tableKey());
            labels = Collections.unmodifiableMap(variables);
        }

        @Override
        public MetricGroup createMetricGroup(String groupName, Map<String, String> ignored) {
            return MetricsGuard.get(
                    stats.metricsInternalErrors,
                    () -> {
                        synchronized (lock) {
                            if (closed || detached || !PaimonMetricDescriptor.isGroup(groupName)) {
                                return PaimonManagedMetricGroup.NOOP;
                            }
                            return groups.computeIfAbsent(
                                    groupName,
                                    key ->
                                            new PaimonManagedMetricGroup(
                                                    key,
                                                    labels,
                                                    stats.metricsInternalErrors,
                                                    kernelCommitReportSeq,
                                                    closeAdmission,
                                                    () -> removeGroup(key)));
                        }
                    },
                    PaimonManagedMetricGroup.NOOP);
        }

        // Pin the histogram itself. A delayed Sink CLOSE can outlive the native group.
        ReadOnlyHistogram commitLatencyHandle() {
            Histogram histogram =
                    createMetricGroup("commit", labels).histogram("commitDuration", 100);
            return histogram instanceof PaimonDualHistogram
                    ? ((PaimonDualHistogram) histogram)::snapshot
                    : new PaimonDualHistogram()::snapshot;
        }

        HistogramSnapshot commitLatency() {
            PaimonManagedMetricGroup group;
            synchronized (lock) {
                group = groups.get("commit");
            }
            return group == null ? new PaimonDualHistogram().snapshot() : group.commitLatency();
        }

        Number sample(String group, String key) {
            PaimonManagedMetricGroup nativeGroup;
            synchronized (lock) {
                nativeGroup = groups.get(group);
            }
            return nativeGroup == null ? -1L : nativeGroup.sample(key);
        }

        void export(String group, String suffix, Map<String, String> extra, ReadOnlyMetric handle) {
            if (!exporting) return;
            MetricsGuard.run(
                    stats.metricsInternalErrors,
                    () -> {
                        Map<String, String> all = new LinkedHashMap<>(extra);
                        all.putAll(labels);
                        PaimonMetricDescriptor descriptor =
                                new PaimonMetricDescriptor(
                                        "paimon_connector_" + suffix,
                                        handle.type(),
                                        group,
                                        all,
                                        "Paimon " + suffix.replace('_', ' '));
                        RegisteredMetricEntry entry =
                                new RegisteredMetricEntry(id, descriptor, handle);
                        long v;
                        synchronized (lock) {
                            if (closed || detached) return;
                            createMetricGroup(group, labels);
                            for (RegisteredMetricEntry existing : entries) {
                                if (existing.descriptor().name().equals(descriptor.name())
                                        && existing.descriptor().labels().equals(all)) return;
                            }
                            entries.add(entry);
                            v = ++version;
                        }
                        PaimonMetricsDispatcher output = dispatcher;
                        if (output != null)
                            output.lifecycle(v, s -> s.onMetricRegistered(id, descriptor, handle));
                    });
        }

        private void removeGroup(String name) {
            long v;
            synchronized (lock) {
                if (groups.remove(name) == null || !exporting) return;
                entries.removeIf(e -> e.descriptor().groupName().equals(name));
                v = ++version;
            }
            PaimonMetricsDispatcher output = dispatcher;
            if (output != null) output.lifecycle(v, s -> s.onMetricGroupClosed(id, name));
        }

        @Override
        public void close() {
            closeAdmission.accept(this::closeNow);
        }

        private void closeNow() {
            List<PaimonManagedMetricGroup> copy;
            synchronized (lock) {
                if (detached) return;
                detached = true;
                copy = new ArrayList<>(groups.values());
            }
            copy.forEach(PaimonManagedMetricGroup::closeNow);
            synchronized (lock) {
                if (scopes.remove(id) != null && exporting && id.generationId() != 0) tracked--;
            }
        }
    }

    /** Reserved for the V2 scan policy. */
    public interface ReadMetricScope extends MetricRegistry, AutoCloseable {
        @Override
        void close();
    }

    public ReadMetricScope openReadScan() {
        return new ReadMetricScope() {
            public MetricGroup createMetricGroup(String name, Map<String, String> variables) {
                return PaimonManagedMetricGroup.NOOP;
            }

            public void close() {}
        };
    }

    @Override
    public void close() {
        List<TableMetricScope> remaining;
        synchronized (lock) {
            closed = true;
            remaining = new ArrayList<>(scopes.values());
        }
        // Only the lifecycle consumer (or construction rollback) bypasses freeze admission.
        remaining.forEach(TableMetricScope::closeNow);
        closeAdmission = Runnable::run;
        dispatcher = null;
    }
}
