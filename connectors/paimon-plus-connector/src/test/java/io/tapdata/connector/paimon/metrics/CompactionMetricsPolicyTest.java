package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static java.util.concurrent.TimeUnit.*;

import io.tapdata.connector.paimon.metrics.CommitMetricsPolicyTest.Fixture;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.write.*;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;

import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.BucketMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

class CompactionMetricsPolicyTest {
    static CompactTask task(Callable<CompactResult> body) {
        return new CompactTask(null) {
            protected CompactResult doCompact() throws Exception {
                return body.call();
            }
        };
    }

    static void run(Fixture f, long id, long duration, long input) {
        long end = f.clock.get();
        long start = end - MILLISECONDS.toNanos(duration);
        Object h = f.table.onSubmitted(id, start);
        f.table.onStarted(id, h, start);
        f.table.onTerminal(
                id,
                h,
                CompactionOutcome.COMPLETED,
                end,
                duration,
                3,
                1,
                input,
                input / 2,
                null,
                null);
    }

    static void empty(PaimonTableMetricsCollector table) {
        assertEquals(0, table.runningTasks.get());
        assertEquals(0, table.waitingTasks.get());
        assertNull(table.runningTask.get());
    }

    @Test
    void initialSummaryIncludesCompactionCompletedInsideFirstBatch(@TempDir Path temp)
            throws Exception {
        try (Local f = new Local(temp)) {
            var table = f.create("first_batch", "2", false, true);
            var event =
                    spy(
                            new TapInsertRecordEvent()
                                    .init()
                                    .table(table.getName())
                                    .after(Map.of("id", 1, "pt", 1)));
            var file = mock(DataFileMeta.class);
            when(file.fileSize()).thenReturn(100L);
            var result = new CompactResult(List.of(file, file), List.of(file));
            var submitted = new AtomicBoolean();
            doAnswer(
                            invocation -> {
                                // Preflight reads the image before the writer is installed.
                                var writer = f.writer(table);
                                if (writer != null && submitted.compareAndSet(false, true)) {
                                    PaimonCompactionLifecycle lifecycle =
                                            field(writer, "compactionLifecycle");
                                    lifecycle.compactionExecutor()
                                            .submit(task(() -> result))
                                            .get(3, SECONDS);
                                    // Future.get precedes the executor's terminal callback.
                                    f.first(EventType.COMPACTION_COMPLETED);
                                    assertEquals(0, f.metrics.stats.totalRecords.get());
                                    f.clock.addAndGet(SECONDS.toNanos(2));
                                }
                                return invocation.callRealMethod();
                            })
                    .when(event)
                    .getAfter();
            f.write(table, event, false);
            f.service.afterInitialSync(f.context, table);
            var summary = f.first(EventType.INITIAL_SYNC_SUMMARY).fields;
            assertEquals(1L, summary.get("totalRecords"));
            assertEquals(1L, summary.get("compactionsCompleted"));
            assertEquals(200L, summary.get("taskCompactionInputBytes"));
            assertEquals(100L, summary.get("taskCompactionOutputBytes"));
            assertEquals(2000L, summary.get("elapsedMs"));
        }
    }

    @Test
    void realTasksFlushAfterThirtySecondsWithoutAnotherEvent() throws Exception {
        try (Fixture f = new Fixture(true)) {
            DataFileMeta file = mock(DataFileMeta.class);
            when(file.fileSize()).thenReturn(100L);
            PaimonCompactionExecutor e = new PaimonCompactionExecutor("t", f.table);
            long start = System.nanoTime();
            try {
                for (int i = 0; i < 5; i++) {
                    e.submit(task(() -> new CompactResult(List.of(file, file), List.of(file))))
                            .get(3, SECONDS);
                    if (i == 0) {
                        var fields = f.first(EventType.COMPACTION_COMPLETED);
                        assertEquals(200L, fields.get("beforeBytes"));
                        assertEquals(0.5, fields.get("compressionRatio"));
                        await(() -> f.thread.getState() == Thread.State.TIMED_WAITING);
                    }
                }
            } finally {
                e.shutdown();
            }
            assertTrue(e.awaitTermination(3, SECONDS));
            empty(f.table);
            while (f.events(EventType.COMPACTION_SUMMARY).isEmpty()
                    && System.nanoTime() - start < SECONDS.toNanos(34)) Thread.sleep(25);
            assertTrue(System.nanoTime() - start >= SECONDS.toNanos(30));
            assertEquals(1, f.events(EventType.COMPACTION_COMPLETED).size());
            assertEquals(1, f.events(EventType.COMPACTION_SUMMARY).size());
            var fields = f.first(EventType.COMPACTION_SUMMARY);
            assertEquals(4L, fields.get("taskCount"));
            assertEquals(800L, fields.get("beforeBytes"));
            assertEquals(400L, fields.get("afterBytes"));
            assertEquals(8L, fields.get("beforeFiles"));
            assertEquals(1000, f.c.stats.taskCompactionInputBytes.get());
        }
    }

    @Test
    void slowLargeZeroAndBoundary() throws Exception {
        try (Fixture f = new Fixture()) {
            run(f, 1, 0, 0);
            run(f, 2, 29999, (256L << 20) - 1);
            run(f, 3, 30000, 100);
            run(f, 4, 1, 256L << 20);
            f.clock.addAndGet(SECONDS.toNanos(30));
            run(f, 5, 1, 100);
            await(() -> f.events(EventType.COMPACTION_COMPLETED).size() == 4);
            assertFalse(f.first(EventType.COMPACTION_COMPLETED).containsKey("compressionRatio"));
            assertEquals(1L, f.first(EventType.COMPACTION_SUMMARY).get("taskCount"));
        }
    }

    @Test
    void sixtyFiveSecondsCrossingSignedWrap() throws Exception {
        try (Fixture f = new Fixture()) {
            long start = Long.MAX_VALUE - SECONDS.toNanos(10);
            f.clock.set(start);
            Object h = f.table.onSubmitted(1, start);
            f.table.onStarted(1, h, start);
            for (int i = 1; i <= 2; i++) {
                int n = i;
                f.clock.set(start + SECONDS.toNanos(30L * i));
                f.c.notifyEarlierDeadline();
                await(() -> f.events(EventType.COMPACTION_IN_PROGRESS).size() == n);
                var fields = f.events(EventType.COMPACTION_IN_PROGRESS).get(i - 1).fields;
                assertEquals(30000L * i, fields.get("runningElapsedMs"));
                assertEquals(50.0 * i, fields.get("threadBusyPct"));
            }
            f.clock.set(start + SECONDS.toNanos(65));
            f.table.onTerminal(
                    1,
                    h,
                    CompactionOutcome.COMPLETED,
                    f.clock.get(),
                    65000,
                    2,
                    1,
                    10,
                    5,
                    null,
                    null);
            assertEquals(100.0, f.first(EventType.COMPACTION_COMPLETED).get("threadBusyPct"));
            empty(f.table);
        }
    }

    @Test
    void silentWithoutOnlineCompaction() throws Exception {
        try (Fixture f = new Fixture()) {
            for (var cap :
                    List.of(
                            new TableMetricCapabilities(BucketMode.BUCKET_UNAWARE, false, false, 5),
                            new TableMetricCapabilities(BucketMode.POSTPONE_MODE, true, false, 5),
                            new TableMetricCapabilities(BucketMode.HASH_FIXED, true, true, 5))) {
                var table = f.c.openTable("db.silent", cap);
                table.bound();
                table.install();
                assertNull(table.onSubmitted(1, 0));
                empty(table);
                table.close();
            }
            f.stop.complete(null);
            f.first(EventType.SERVICE_STOP_SUMMARY);
            assertEquals(1, f.events.size());
        }
    }

    @Test
    void workerCreationFailureRollsBackSubmissionAndPreservesControlFailure() throws Exception {
        try (Fixture f = new Fixture(true)) {
            var e = new PaimonCompactionExecutor("t", f.table);
            ThreadPoolExecutor pool = field(e, "delegate");
            var denied = new SecurityException("worker creation denied");
            pool.setThreadFactory(
                    worker -> {
                        assertEquals(1, e.outstandingCount());
                        assertEquals(1, f.table.waitingTasks.get());
                        throw denied;
                    });
            try {
                assertSame(
                        denied,
                        assertThrows(
                                SecurityException.class, () -> e.submit(task(CompactResult::new))));
                assertEquals(0, e.outstandingCount());
                empty(f.table);
                assertSame(denied, assertThrows(IllegalStateException.class, e::audit).getCause());
            } finally {
                e.shutdown();
                assertTrue(e.awaitTermination(3, SECONDS));
            }
        }
    }

    @Test
    void failedFileSizeCapturePreservesSuccessWithoutAggregatingUnknownSizes() throws Exception {
        try (Fixture f = new Fixture(true)) {
            var file = mock(DataFileMeta.class);
            var broken = mock(DataFileMeta.class);
            when(file.fileSize()).thenReturn(100L);
            when(broken.fileSize()).thenThrow(new IllegalStateException("unavailable"));
            var result = new CompactResult(file, broken);
            // Isolate the observer from CompactTask's own debug logging, which reads fileSize().
            var brokenTask = mock(CompactTask.class);
            when(brokenTask.call()).thenReturn(result);
            var e = new PaimonCompactionExecutor("t", f.table);
            try {
                // An invalid sample must not open a throttle window for the next valid task.
                assertSame(result, e.submit(brokenTask).get(3, SECONDS));
                for (int i = 0; i < 2; i++) {
                    e.submit(task(() -> new CompactResult(file, file))).get(3, SECONDS);
                }
                assertSame(result, e.submit(brokenTask).get(3, SECONDS));
            } finally {
                e.shutdown();
                assertTrue(e.awaitTermination(3, SECONDS));
            }
            e.audit();
            empty(f.table);
            assertEquals(2, f.c.stats.metricsInternalErrors.get());
            assertEquals(4, f.c.stats.compactionsCompleted.get());
            assertEquals(0, f.c.stats.compactionFailures.get());
            assertEquals(200, f.c.stats.taskCompactionInputBytes.get());
            assertEquals(200, f.c.stats.taskCompactionOutputBytes.get());
            f.stop.complete(null);
            f.first(EventType.SERVICE_STOP_SUMMARY);
            var completed = f.events(EventType.COMPACTION_COMPLETED);
            assertEquals(3, completed.size());
            assertEquals(100L, completed.get(1).fields.get("beforeBytes"));
            var fields = completed.get(2).fields;
            assertEquals(4L, fields.get("completedTotal"));
            for (var key :
                    List.of(
                            "beforeFiles",
                            "afterFiles",
                            "beforeBytes",
                            "afterBytes",
                            "compressionRatio")) {
                assertFalse(fields.containsKey(key), key);
            }
            var summary = f.first(EventType.COMPACTION_SUMMARY);
            assertEquals(1L, summary.get("taskCount"));
            assertEquals(100L, summary.get("beforeBytes"));
            assertEquals(100L, summary.get("afterBytes"));
        }
    }

    @Test
    void m08CompletionBeforeCallerReceivesFutureAndRejectedRollback() throws Exception {
        try (Fixture f = new Fixture(true)) {
            var e = new PaimonCompactionExecutor("t", f.table);
            // Wait only for FutureTask's result while the submitting thread owns controlLock.
            // GuardedFuture.run's outer finally cannot retire the handle until submit releases it.
            var pool =
                    new ThreadPoolExecutor(1, 1, 0, MILLISECONDS, new LinkedBlockingQueue<>()) {
                        @Override
                        public void execute(Runnable command) {
                            super.execute(command);
                            try {
                                ((Future<?>) command).get(3, SECONDS);
                            } catch (Exception failure) {
                                throw new AssertionError(failure);
                            }
                            assertEquals(0, f.table.waitingTasks.get());
                            assertEquals(1, f.table.runningTasks.get());
                            assertNotNull(f.table.runningTask.get());
                        }
                    };
            set(e, "delegate", pool);
            try {
                assertTrue(e.submit(task(CompactResult::new)).isDone());
                await(() -> f.c.stats.compactionsCompleted.get() == 1);
                empty(f.table);
            } finally {
                e.shutdown();
            }
            assertTrue(e.awaitTermination(3, SECONDS));
            assertThrows(
                    RejectedExecutionException.class, () -> e.submit(task(CompactResult::new)));
            empty(f.table);
        }
    }

    @Test
    void m08AdmittedSubmitPausedAtExecuteThenLateTerminalAfterFreeze() throws Exception {
        try (Fixture f = new Fixture(true)) {
            var e = new PaimonCompactionExecutor("t", f.table);
            ThreadPoolExecutor pool = field(e, "delegate");
            CountDownLatch paused = new CountDownLatch(1), release = new CountDownLatch(1);
            pool.setThreadFactory(
                    worker -> {
                        paused.countDown();
                        try {
                            release.await(5, SECONDS);
                        } catch (InterruptedException x) {
                            throw new AssertionError(x);
                        }
                        return new Thread(worker);
                    });
            try {
                var future = CompletableFuture.supplyAsync(() -> e.submit(task(CompactResult::new)));
                assertTrue(paused.await(3, SECONDS));
                f.stop.complete(null);
                f.first(EventType.SERVICE_STOP_SUMMARY);
                release.countDown();
                future.get(3, SECONDS).get(3, SECONDS);
            } finally {
                release.countDown();
                e.shutdownNow();
            }
            assertTrue(e.awaitTermination(3, SECONDS));
            empty(f.table);
            assertEquals(0, f.c.stats.compactionsCompleted.get());
            assertEquals(1, f.events.size());
        }
    }

    @Test
    void m09WaitingOnlyAndDuplicateTerminalAfterFreeze() throws Exception {
        try (Fixture f = new Fixture()) {
            Object a = f.table.onSubmitted(1, 0), b = f.table.onSubmitted(17, 0);
            f.table.onStarted(1, a, 0);
            f.stop.complete(null);
            f.first(EventType.SERVICE_STOP_SUMMARY);
            for (CompactionOutcome outcome :
                    List.of(
                            CompactionOutcome.CONTROL_FAILURE,
                            CompactionOutcome.CANCELLED_BEFORE_START)) {
                f.table.onTerminal(17, b, outcome, 10, 0, 0, 0, 0, 0, null, null);
                assertEquals(1, f.table.runningTasks.get());
                assertSame(a, f.table.runningTask.get());
                assertEquals(0, f.table.waitingTasks.get());
            }
            f.table.onTerminal(1, a, CompactionOutcome.COMPLETED, 10, 0, 0, 0, 0, 0, null, null);
            empty(f.table);
            assertEquals(1, f.events.size());
        }
    }

    static void lateIo(Fixture f) throws Exception {
        var observer = spy(f.table);
        AtomicBoolean outside = new AtomicBoolean();
        AtomicReference<CompactionOutcome> actual = new AtomicReference<>();
        var lifecycle = PaimonCompactionLifecycle.forTable("t", observer);
        var e = (PaimonCompactionExecutor) lifecycle.compactionExecutor();
        Object lock = field(e, "controlLock");
        doAnswer(
                        i -> {
                            outside.set(!Thread.holdsLock(lock));
                            actual.set(i.getArgument(2));
                            return i.callRealMethod();
                        })
                .when(observer)
                .onTerminal(
                        anyLong(), any(), any(), anyLong(), anyLong(), anyInt(), anyInt(),
                        anyLong(), anyLong(), any(), any());
        var stop = new PaimonStopController("abcdefgh", 20, 1, 30);
        stop.start();
        var attempt = stop.beginFinal("t", 1, lifecycle);
        CountDownLatch entered = new CountDownLatch(1);
        IOException io = new IOException("private");
        e.submit(
                task(
                        () -> {
                            entered.countDown();
                            try {
                                new CountDownLatch(1).await(5, SECONDS);
                            } catch (InterruptedException expected) {
                                throw io;
                            }
                            return new CompactResult();
                        }));
        assertTrue(entered.await(3, SECONDS));
        assertSame(attempt, stop.pollCancellation());
        attempt.requestCancellation();
        assertTrue(e.awaitTermination(3, SECONDS));
        assertSame(io, assertThrows(IllegalStateException.class, e::audit).getCause());
        assertTrue(outside.get());
        assertEquals(CompactionOutcome.CONTROL_FAILURE, actual.get());
        empty(f.table);
    }

    @Test
    void m10IndependentIoAfterCancellationIsControlFailure() throws Exception {
        try (Fixture f = new Fixture(true)) {
            lateIo(f);
            assertEquals(1, f.c.stats.compactionFailures.get());
        }
    }
}
