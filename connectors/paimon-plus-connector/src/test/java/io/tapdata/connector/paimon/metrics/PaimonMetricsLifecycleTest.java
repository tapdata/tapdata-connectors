package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.AlertMetricsPolicyTest.alert;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static java.util.concurrent.TimeUnit.SECONDS;

import io.tapdata.connector.paimon.metrics.CommitMetricsPolicyTest.Fixture;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.service.*;
import io.tapdata.connector.paimon.write.*;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterRuntimeFactory;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.crosspartition.GlobalIndexAssigner;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.RocksDBException;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.LongSupplier;

class PaimonMetricsLifecycleTest {
    @TempDir Path temp;

    @Test
    void stopDoesNotRepeatFirstStickyFailureWhenAnotherTableFinishesReportingFirst()
            throws Exception {
        try (Fixture f = new Fixture()) {
            var a = f.table;
            var b = f.c.openTable("db.b", a.capabilities);
            b.bound();
            b.install();
            var failureA = new IllegalStateException("sticky failure");
            var failureB = new IOException("second table");
            assertTrue(a.beginCommit(CommitTrigger.SIZE));
            assertTrue(b.beginCommit(CommitTrigger.SIZE));
            // A wins the service's sticky-failure race, but B reaches finishCommit first.
            b.finishCommit(failureB);
            a.finishCommit(failureA);
            f.stop.complete(failureA);

            var summary = f.first(EventType.SERVICE_STOP_SUMMARY);
            assertSame(failureA, f.stop.terminal().failure);
            assertEquals("FAILED", summary.get("outcome"));
            assertEquals(2L, summary.get("commitFailures"));
            assertFalse(
                    f.events(EventType.DIAGNOSTIC_FAILURE).stream()
                            .anyMatch(e -> "STOP_CONTROL".equals(e.fields.get("failureStage"))));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void stickyCommitFailureSurvives130TablesInEitherReportOrder(boolean reportLast)
            throws Exception {
        var f = new Local(temp);
        var first = new IllegalStateException("table 1");
        var workers = Executors.newFixedThreadPool(8);
        try {
            var record =
                    PaimonService.class.getDeclaredMethod(
                            "recordStickyFailure", Throwable.class, FailureStage.class, String.class);
            record.setAccessible(true);
            var capabilities = new TableMetricCapabilities(BucketMode.HASH_FIXED, true, false, 30);
            var tables = new ArrayList<PaimonTableMetricsCollector>();
            // Admit every commit before the first failure fences new ingress.
            for (int i = 1; i <= 130; i++) {
                var table = f.metrics.openTable("db.t" + i, capabilities);
                table.bound();
                table.install();
                assertTrue(table.beginCommit(CommitTrigger.SIZE));
                tables.add(table);
            }
            var winner = tables.get(0);
            record.invoke(f.service, first, null, winner.table);
            if (!reportLast) winner.finishCommit(first);
            var others = new ArrayList<Callable<Void>>();
            for (var table : tables.subList(1, tables.size())) {
                others.add(
                        () -> {
                            var failure = new IOException(table.table);
                            record.invoke(f.service, failure, null, table.table);
                            table.finishCommit(failure);
                            return null;
                        });
            }
            for (var result : workers.invokeAll(others, 10, SECONDS)) result.get();
            if (reportLast) winner.finishCommit(first);
        } finally {
            workers.shutdownNow();
            try {
                f.close();
            } catch (IllegalStateException sticky) {
                assertSame(first, sticky);
            }
        }
        var summary = f.first(EventType.SERVICE_STOP_SUMMARY);
        assertSame(first, f.stop.terminal().failure);
        assertEquals("FAILED", summary.fields.get("outcome"));
        assertEquals(130L, summary.fields.get("commitFailures"));
        var alerts = f.events(EventType.DEGRADATION_ALERT);
        assertEquals(130, alerts.size());
        assertTrue(alerts.stream().allMatch(e -> "COMMIT_FAILED".equals(e.fields.get("alertCode"))));
        assertEquals("db.t1", alerts.get(reportLast ? 129 : 0).tableKey);
        assertEquals(
                0,
                f.events(EventType.DIAGNOSTIC_FAILURE).stream()
                        .filter(e -> "STOP_CONTROL".equals(e.fields.get("failureStage")))
                        .count());
    }

    @ParameterizedTest
    @ValueSource(strings = {"BUDGET_EXHAUSTED", "STOP_CANCELLED", "NATIVE_FAILURE", "ADMITTED"})
    void m11FinalAttempt(String reason) throws Exception {
        try (Fixture f = new Fixture()) {
            boolean budget = !"BUDGET_EXHAUSTED".equals(reason);
            var controller = new PaimonStopController("abcdefgh", 20, 1, budget ? 2 : 30);
            set(controller, "nanoClock", (LongSupplier) f.clock::get);
            f.ctx.attachStopScope(new PaimonStopResources().scope("t", controller));
            if (reason.equals("NATIVE_FAILURE")) {
                var executor = new PaimonCompactionExecutor("t");
                var failed =
                        executor.submit(
                                CompactionMetricsPolicyTest.task(
                                        () -> {
                                            throw new IOException();
                                        }));
                executor.shutdown();
                assertTrue(executor.awaitTermination(3, SECONDS));
                ExecutionException failure = assertThrows(ExecutionException.class, failed::get);
                when(f.writer.prepareFinalCommit(7)).thenThrow(failure);
            }
            if (reason.equals("ADMITTED")) {
                var msg = CommitMetricsPolicyTest.indexMessage();
                when(f.writer.prepareFinalCommit(7)).thenReturn(List.of(msg));
            }
            var result =
                    f.ctx.closeForStop(
                            true,
                            phase -> {
                                if ("FINAL_PREPARE".equals(phase)
                                        && reason.equals("STOP_CANCELLED")) {
                                    f.clock.set(SECONDS.toNanos(2));
                                    var attempt = controller.pollCancellation();
                                    assertTrue(attempt.hasInitialPrepareBudget());
                                    attempt.requestCancellation();
                                }
                                if ("FINAL_COMMIT".equals(phase)) {
                                    f.clock.set(SECONDS.toNanos(2));
                                    assertNull(controller.pollCancellation());
                                }
                            });
            assertEquals(result, f.ctx.closeForStop(true, phase -> fail("second attempt")));
            if (reason.equals("ADMITTED")) {
                verify(f.committer).commit(eq(7L), anyList());
                assertEquals(0, f.c.stats.compactionDiscardedTables.get());
                assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS, result);
            } else {
                assertEquals(
                        PaimonTableWriteContext.StopOutcome.SUCCESS_COMPACTION_DISCARDED, result);
                var fields = alert(f, AlertCode.COMPACTION_DISCARDED_ON_STOP);
                assertEquals(reason, fields.get("discardReason"));
                assertEquals(budget, fields.get("hasInitialPrepareBudget"));
                assertEquals(7L, fields.get("identifier"));
                assertEquals(1, f.c.stats.compactionDiscardedTables.get());
                assertEquals(0, f.c.stats.alertsSuppressedTotal.get());
                if (!reason.equals("NATIVE_FAILURE"))
                    verify(f.writer, never()).prepareFinalCommit(anyLong());
            }
        }
    }

    @Test
    void m20EmptyAndNonEmptyMilestonesAndCompleteStopCounters() throws Exception {
        Local f = new Local(temp);
        try {
            var empty = f.create("empty", "2", false, true);
            f.service.afterInitialSync(f.context, empty);
            var e = f.first(EventType.INITIAL_SYNC_SUMMARY);
            assertTrue(e.priorityTaskLog);
            assertEquals(0L, e.fields.get("totalRecords"));
            assertEquals(0.0, e.fields.get("avgTps"));
            assertTrue((long) e.fields.get("elapsedMs") >= 0);
            var t = f.create("full", "2", false, true);
            f.insert(t, 1, false);
            f.insert(t, 2, false);
            f.clock.addAndGet(SECONDS.toNanos(1));
            f.service.afterInitialSync(f.context, t);
            await(() -> f.events(EventType.INITIAL_SYNC_SUMMARY).size() == 2);
            var fields = f.events(EventType.INITIAL_SYNC_SUMMARY).get(1).fields;
            assertEquals(2L, fields.get("totalRecords"));
            assertEquals(2L, fields.get("totalEmittedRows"));
            assertTrue((long) fields.get("filesAdded") > 0);
            assertTrue((double) fields.get("avgTps") > 0);
            assertTrue(
                    fields.keySet()
                            .containsAll(
                                    List.of(
                                            "bucketMode",
                                            "ins",
                                            "upd",
                                            "del",
                                            "finalCommitDurationMs",
                                            "compactionsCompleted",
                                            "taskCompactionInputBytes",
                                            "taskCompactionOutputBytes",
                                            "bufferPreemptTotal")));
            f.metrics.stats.sinkFailures.set(7);
            f.metrics.stats.alertStateEvictions.set(4);
        } finally {
            f.close();
        }
        var summary = f.first(EventType.SERVICE_STOP_SUMMARY);
        Thread worker = field(f.stop, "worker");
        worker.join(3000);
        assertFalse(worker.isAlive());
        assertTrue(f.stop.terminal().diagnostics.contains("executorTerminated=true"));
        assertNull(field(f.stop, "finalAttempt"));
        assertTrue(summary.priorityTaskLog);
        assertEquals("SUCCESS", summary.fields.get("outcome"));
        assertEquals(2L, summary.fields.get("totalRecords"));
        assertEquals(2L, summary.fields.get("totalTablesOpened"));
        assertEquals(7L, summary.fields.get("sinkFailures"));
        assertEquals(4L, summary.fields.get("alertStateEvictions"));
        assertEquals(
                Set.of(
                        ("outcome uptimeMs totalTablesOpened totalRecords totalEmittedRows avgTps"
                                        + " totalCommits commitRetries commitFailures stateSaveFailures"
                                        + " compactionsCompleted compactionFailures compactionDiscardedTables"
                                        + " taskCompactionInputBytes taskCompactionOutputBytes"
                                        + " bufferPreemptTotal offsetCallbacksInvoked offsetCallbacksSucceeded"
                                        + " offsetCallbacksFailed offsetCallbackPublishFailed alertsTotal"
                                        + " alertsSuppressedTotal droppedEngineEvents droppedTaskLogs"
                                        + " sinkDroppedEvents sinkFailures lifecycleDispatchOverflows"
                                        + " alertStateEvictions tableSeriesBudgetOverflows"
                                        + " metricsInternalErrors")
                                .split(" ")),
                summary.fields.keySet());
        await(() -> f.taskLines.stream().anyMatch(s -> s.contains("event=service_stop_summary")));
        assertEquals(
                2,
                f.taskLines.stream().filter(s -> s.contains("event=initial_sync_summary")).count());
        assertEquals(3, f.taskLines.stream().filter(s -> s.startsWith("[paimon-metrics]")).count());
    }

    @Test
    void m20CloseAfterFreezeCannotLoseCommitOrCompactionBuckets() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(1, 1, false, false);
            f.ctx.commit();
            f.ctx.commit();
            CompactionMetricsPolicyTest.run(f, 1, 1, 1);
            CompactionMetricsPolicyTest.run(f, 2, 1, 1);
            java.util.concurrent.locks.ReentrantReadWriteLock lock = field(f.c, "lifecycleRwLock");
            lock.readLock().lock();
            try {
                f.stop.complete(null);
                f.table.close();
                f.c.onResourcesClosed();
                assertTrue(f.events(EventType.SERVICE_STOP_SUMMARY).isEmpty());
            } finally {
                lock.readLock().unlock();
            }
            f.first(EventType.SERVICE_STOP_SUMMARY);
            for (var type : List.of(EventType.COMMIT_SUMMARY, EventType.COMPACTION_SUMMARY)) {
                assertEquals(1, f.events(type).size());
                assertTrue(
                        f.events.indexOf(f.events(type).get(0))
                                < f.events.indexOf(
                                        f.events(EventType.SERVICE_STOP_SUMMARY).get(0)));
            }
        }
    }

    @Test
    void m20RecoveryKeepsNativeAndConnectorGroupsUntilSummaryThenClosesExactlyOnce()
            throws Exception {
        List<String> order = new CopyOnWriteArrayList<>();
        PaimonMetricsSink sink =
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent event) {
                        if (event.type == EventType.SERVICE_STOP_SUMMARY) order.add("summary");
                    }

                    public void onMetricGroupClosed(MetricScopeId id, String group) {
                        order.add(id.generationId() + "/" + group);
                    }

                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        order.add("reconcile/" + live.size());
                    }

                    public void close() {
                        order.add("closed");
                    }
                };
        Local f = new Local(temp, true, ignored -> {}, false, sink);
        f.insert(f.create("t", "2", false, true), 1, true);
        var before = f.metrics.registry.snapshotActiveMetrics();
        Set<String> groups = new HashSet<>();
        for (var entry : before.live)
            groups.add(entry.scope().generationId() + "/" + entry.descriptor().groupName());
        assertTrue(groups.contains("1/commit"));
        assertTrue(groups.contains("1/connectorWrite"));
        var recover = PaimonService.class.getDeclaredMethod("recoverRetainedResources");
        recover.setAccessible(true);
        java.util.concurrent.locks.ReentrantReadWriteLock lock =
                field(f.metrics, "lifecycleRwLock");
        lock.readLock().lock();
        try {
            // Real recovery closes the native committer and the collector while the control
            // thread cannot yet take the write lock to publish its terminal summary.
            f.stop.start();
            f.stop.retain(f.stop.timeoutFailure(), f.service);
            recover.invoke(f.service);
            assertTrue(f.writers.isEmpty());
            assertEquals(before.live, f.metrics.registry.snapshotActiveMetrics().live);
            assertTrue(order.isEmpty());
        } finally {
            lock.readLock().unlock();
        }
        await(() -> order.contains("closed"));
        assertEquals(groups.size() + 3, order.size());
        assertEquals("summary", order.get(0));
        assertEquals(groups, new HashSet<>(order.subList(1, order.size() - 2)));
        assertEquals(
                List.of("reconcile/0", "closed"), order.subList(order.size() - 2, order.size()));
    }

    @Test
    void m12BackgroundReaperAfterRetainWithoutSecondClose() throws Exception {
        CountDownLatch closed = new CountDownLatch(1);
        Local f =
                new Local(
                        temp,
                        true,
                        x -> {},
                        true,
                        new PaimonMetricsSink() {
                            public void onEvent(PaimonMetricEvent e) {}

                            public void close() {
                                closed.countDown();
                            }
                        });
        f.insert(f.create("t", "2", false, true), 1, true);
        f.stop.start();
        f.stop.retain(f.stop.timeoutFailure(), f.service);
        var terminal = f.first(EventType.SERVICE_STOP_SUMMARY);
        assertEquals("FAILED_RETAINED", terminal.fields.get("outcome"));
        assertTrue(closed.await(12, SECONDS));
        assertTrue(f.metrics.registry.snapshotActiveMetrics().live.isEmpty());
        assertTrue(f.writers.isEmpty());
        assertEquals(1, f.events(EventType.SERVICE_STOP_SUMMARY).size());
    }

    @Test
    void m13FailedKeyBootstrapRepeatedRecoveryClosesEachGroupOnce() throws Exception {
        List<String> groups = new CopyOnWriteArrayList<>();
        AtomicInteger closes = new AtomicInteger();
        Local f =
                new Local(
                        temp,
                        true,
                        x -> {},
                        true,
                        new PaimonMetricsSink() {
                            public void onEvent(PaimonMetricEvent e) {}

                            public void onMetricGroupClosed(MetricScopeId id, String group) {
                                if (id.generationId() > 0) groups.add(group);
                            }

                            public void close() {
                                closes.incrementAndGet();
                            }
                        });
        f.create("t", "-1", true, true);
        var table = (FileStoreTable) f.catalog.getTable(Identifier.create("default", "t"));
        var runtime = mock(PaimonBucketWriterRuntimeFactory.class);
        var assigner = mock(GlobalIndexAssigner.class);
        when(runtime.createGlobalIndexAssigner(table)).thenReturn(assigner);
        when(runtime.createIndexBootstrapReader(table)).thenReturn(mock(RecordReader.class));
        RocksDBException failure = new RocksDBException("No space left on device");
        doThrow(failure).when(assigner).endBoostrap(false);
        AtomicBoolean permit = new AtomicBoolean();
        doAnswer(
                        i -> {
                            if (!permit.get()) throw new IOException("retry");
                            return null;
                        })
                .when(assigner)
                .close();
        PaimonStopResources resources = field(f.service, "stopResources");
        var scope = resources.scope("writer default.t", f.stop);
        var recover = PaimonService.class.getDeclaredMethod("recoverRetainedResources");
        recover.setAccessible(true);
        try {
            var error =
                    assertThrows(
                            PaimonTableWriteContextFactory.IncompleteCleanupException.class,
                            () ->
                                    PaimonTableWriteContextFactory.create(
                                            "default.t",
                                            "t",
                                            table,
                                            "user",
                                            temp.resolve("work").toString(),
                                            0,
                                            PaimonTableWriteContext.CommitStateStore.NOOP,
                                            runtime,
                                            PaimonWriteSemanticContractResolver.resolve(
                                                    "default.t", table),
                                            scope,
                                            f.metrics));
            assertSame(failure, error.getCause());
            assertEquals(
                    "FAILED_RETAINED",
                    f.first(EventType.SERVICE_STOP_SUMMARY).fields.get("outcome"));
            for (int i = 0; i < 2; i++) {
                recover.invoke(f.service);
                assertFalse(resources.isEmpty());
                assertEquals(0, closes.get());
            }
        } finally {
            permit.set(true);
            recover.invoke(f.service);
        }
        await(() -> closes.get() == 1);
        assertTrue(resources.isEmpty());
        assertTrue(groups.contains("commit"));
        assertEquals(groups.size(), new HashSet<>(groups).size());
        assertEquals(1, f.events(EventType.SERVICE_STOP_SUMMARY).size());
        assertTrue(f.metrics.registry.snapshotActiveMetrics().live.isEmpty());
    }
}
