package io.tapdata.connector.paimon.metrics;

import static org.junit.jupiter.api.Assertions.*;

import io.tapdata.connector.paimon.config.PaimonConfig;

import org.apache.paimon.metrics.MetricGroup;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

class PaimonMetricsRegistryUnitTest {
    final ServiceLifetimeStats stats = new ServiceLifetimeStats(0);
    final PaimonMetricsRegistry registry =
            new PaimonMetricsRegistry(
                    "abcdefgh",
                    "012345abcdef",
                    PaimonMetricsConfig.from(new PaimonConfig()),
                    stats);

    @Test
    void nativeGroupsAndClosedNoops() {
        var scope = registry.openTable("db.t");
        MetricGroup group =
                scope.createMetricGroup("commit", Map.of("table", "bad", "owner", "root"));
        assertSame(group, scope.createTableMetricGroup("commit", "bad"));
        assertEquals(Map.of("warehouse", "012345abcdef", "table", "db.t"), group.getAllVariables());
        var h = group.histogram("commitDuration", 100);
        assertSame(h, group.histogram("commitDuration", 100));
        h.update(1000);
        assertEquals(1, scope.kernelCommitReportSeq.get());
        assertSame(PaimonManagedMetricGroup.NOOP, scope.createTableMetricGroup("unknown", "db.t"));
        group.close();
        group.close();
        scope.close();
        var noop = scope.createTableMetricGroup("writerBuffer", "db.t");
        noop.counter("c").inc();
        assertEquals(0, noop.counter("c").getCount());
        assertNotNull(noop.histogram("duration", 1).getStatistics());
        assertNotNull(noop.gauge("bad", null));
        assertTrue(registry.snapshotActiveMetrics().live.isEmpty());
    }

    @Test
    void faultsAreIsolatedAndInterruptPreserved() {
        var scope = registry.openTable("db.t");
        var group = scope.createMetricGroup("writerBuffer", Collections.emptyMap());
        var gauge =
                group.gauge(
                        "bad",
                        () -> {
                            throw new AssertionError();
                        });
        Thread.currentThread().interrupt();
        try {
            assertNull(gauge.getValue());
            group.counter("c").inc();
            assertEquals(0, group.histogram("c", 10).getCount());
            for (Error error : new Error[] {new AssertionError(), new LinkageError()}) {
                new PaimonDualHistogram(
                                stats.metricsInternalErrors,
                                () -> {
                                    throw error;
                                })
                        .update(3);
            }
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(stats.metricsInternalErrors.get() >= 4);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void versionBudgetAndGenerationOwnership() {
        var first = registry.openTable("db.t");
        first.export(
                "connectorWrite",
                "microbatch_buffered_records",
                Map.of(),
                PaimonMetricsRegistry.gauge(() -> 2));
        var snap = registry.snapshotActiveMetrics();
        assertEquals(1, snap.live.size());
        assertEquals("012345abcdef", snap.live.get(0).descriptor().labels().get("warehouse"));
        assertThrows(UnsupportedOperationException.class, snap.live::clear);
        for (int i = 1; i < 1024; i++) registry.openTable("db.t" + i);
        var overflow = registry.openTable("db.more");
        overflow.export(
                "connectorWrite",
                "microbatch_buffered_records",
                Map.of(),
                PaimonMetricsRegistry.gauge(() -> 1));
        assertEquals(1, stats.tableSeriesBudgetOverflows.get());
        assertEquals(1, registry.snapshotActiveMetrics().live.size());
        first.close();
        var next = registry.openTable("db.t");
        next.export(
                "connectorWrite",
                "microbatch_buffered_records",
                Map.of(),
                PaimonMetricsRegistry.gauge(() -> 3));
        first.close();
        assertTrue(next.id.generationId() > first.id.generationId());
        assertTrue(registry.snapshotActiveMetrics().snapshotVersion > snap.snapshotVersion);
        assertEquals(next.id, registry.snapshotActiveMetrics().live.get(0).scope());
        registry.close();
        assertTrue(registry.snapshotActiveMetrics().live.isEmpty());
    }
}
