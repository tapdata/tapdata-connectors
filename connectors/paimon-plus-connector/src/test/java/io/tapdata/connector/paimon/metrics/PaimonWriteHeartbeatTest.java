package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.field;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.Local;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import io.tapdata.connector.paimon.write.PaimonCompactionExecutor;
import io.tapdata.connector.paimon.write.PaimonCompactionLifecycle;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.table.BucketMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongSupplier;

class PaimonWriteHeartbeatTest {
    @TempDir Path temp;

    static HeartbeatEvent heartbeat() {
        HeartbeatEvent h = new HeartbeatEvent().init().referenceTime(100L);
        h.addInfo("syncStage", "CDC");
        h.addInfo("sourceTime", 100L);
        h.addInfo("streamOffset", "never-export");
        h.addInfo("nodeIds", List.of("source"));
        return h;
    }

    @Test
    void disabledMetricsSkipNativeCountsAndCompactionAndCallbackTiming() throws Exception {
        AtomicInteger callbacks = new AtomicInteger();
        try (Local f = new Local(temp, false, ignored -> callbacks.incrementAndGet())) {
            var fixed = f.create("fixed", "2", false, true);
            var dynamic = f.create("dynamic", "-1", false, true);
            f.insert(fixed, 1, true);
            f.insert(dynamic, 2, true);

            var writer = f.writer(fixed);
            PaimonCompactionLifecycle lifecycle = field(writer, "compactionLifecycle");
            var executor = lifecycle.compactionExecutor();
            assertSame(PaimonCompactionObserver.NOOP, field(executor, "observer"));
            var future = executor.submit(task(() -> {}));
            future.get(3, TimeUnit.SECONDS);
            Object state = field(future, "state");
            assertEquals(Boolean.TRUE, field(state, "entered"));

            // Inspect the invocation that actually entered the STOP gate, without timing the test.
            var gate = spy(f.stop);
            set(f.service, "stopController", gate);
            try {
                f.service.processHeartbeat(heartbeat());
            } finally {
                set(f.service, "stopController", f.stop);
            }
            var invoked =
                    org.mockito.ArgumentCaptor.forClass(PaimonStopController.CheckedRunnable.class);
            verify(gate).run(eq("offset callback"), invoked.capture());
            assertEquals(1, callbacks.get());
            assertAll(
                    () -> assertEquals(0L, writer.emittedRows()),
                    () -> assertEquals(0L, f.writer(dynamic).emittedRows()),
                    () -> assertEquals(Long.valueOf(0), field(state, "start")),
                    () -> assertEquals(Long.valueOf(0), field(invoked.getValue(), "started")));
        }
    }

    @Test
    void realHeartbeatCountsLogicalDmlAndLeavesIdleTablesAndTaskLogSilent() throws Exception {
        try (Local f = new Local(temp)) {
            var t = f.create("active", "2", false, true);
            f.service.afterInitialSync(f.context, f.create("idle", "2", false, true));
            f.insert(t, 1, false);
            f.service.afterInitialSync(f.context, t);
            f.write(
                    t,
                    new TapUpdateRecordEvent()
                            .init()
                            .table("active")
                            .before(Map.of("id", 1, "pt", 1))
                            .after(Map.of("id", 1, "pt", 2)),
                    true);
            f.write(
                    t,
                    new TapDeleteRecordEvent()
                            .init()
                            .table("active")
                            .before(Map.of("id", 1, "pt", 2)),
                    true);
            f.service.processHeartbeat(heartbeat());
            assertTrue(f.events(EventType.WRITE_HEARTBEAT).isEmpty());
            assertTrue(f.events(EventType.SERVICE_HEARTBEAT).isEmpty());
            f.tick();
            var write = f.first(EventType.WRITE_HEARTBEAT);
            assertEquals(EventType.WRITE_HEARTBEAT, write.type);
            assertEquals("default.active", write.tableKey);
            assertEquals("MIXED", write.fields.get("syncStage"));
            for (String k : List.of("ins", "upd", "del")) assertEquals(1L, write.fields.get(k));
            assertEquals(3L, write.fields.get("records"));
            assertEquals(4L, write.fields.get("emittedRows"));
            assertFalse(
                    write.fields.keySet().stream()
                            .anyMatch(k -> k.matches("(?i).*(compaction|level0|offset).*")));
            var service = f.first(EventType.SERVICE_HEARTBEAT);
            assertEquals(EventType.SERVICE_HEARTBEAT, service.type);
            assertEquals(1, service.fields.get("activeTables"));
            assertEquals(2, service.fields.get("totalTables"));
            assertEquals(1L, service.fields.get("offsetCallbacksSucceeded"));
            assertTrue(service.fields.containsKey("offsetCallbackP95Ms"));
            assertFalse(service.fields.toString().contains("never-export"));
            assertTrue(
                    f.taskLines.stream()
                            .noneMatch(
                                    line ->
                                            line.contains("heartbeat")
                                                    || line.contains("commit_completed")
                                                    || line.contains("commit_summary")));
            f.tick();
            f.service.close();
            await(() -> f.events.stream().anyMatch(e -> e.type == EventType.SERVICE_STOP_SUMMARY));
            assertEquals(1, f.events(EventType.WRITE_HEARTBEAT).size());
            assertEquals(1, f.events(EventType.SERVICE_HEARTBEAT).size());
            assertEquals(1, f.events(EventType.SERVICE_STOP_SUMMARY).size());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "HASH_FIXED",
                "HASH_DYNAMIC",
                "KEY_DYNAMIC",
                "BUCKET_UNAWARE",
                "POSTPONE_MODE"
            })
    void m25AllFiveRoutesAndNativeRowKindFilter(String mode) throws Exception {
        try (Local f = new Local(temp)) {
            boolean append = mode.equals("BUCKET_UNAWARE");
            boolean postpone = mode.equals("POSTPONE_MODE");
            var t =
                    f.create(
                            "route",
                            postpone ? "-2" : mode.equals("HASH_FIXED") ? "2" : "-1",
                            postpone || mode.equals("KEY_DYNAMIC"),
                            !append);
            f.insert(t, 1, true);
            assertEquals(BucketMode.valueOf(mode), f.writer(t).bucketMode());
            assertEquals(1L, f.writer(t).emittedRows());
            if (append) {
                f.write(
                        t,
                        new TapDeleteRecordEvent()
                                .init()
                                .table("route")
                                .before(Map.of("id", 1, "pt", 1)),
                        true);
                assertEquals(2L, f.writer(t).emittedRows());
                var scan =
                        f.catalog
                                .getTable(Identifier.create("default", "route"))
                                .newReadBuilder()
                                .newScan();
                assertEquals(1, scan.plan().splits().stream().mapToLong(s -> s.rowCount()).sum());
            }
            f.tick();
            var write = f.first(EventType.WRITE_HEARTBEAT);
            assertEquals(mode, write.fields.get("bucketMode"));
            assertEquals(append ? 2L : 1L, write.fields.get("emittedRows"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"afterOnly", "withBefore", "changedKey"})
    void m25KeyDynamicDeduplicateWithExistingIndex(String path) throws Exception {
        try (Local f = new Local(temp)) {
            boolean change = path.equals("changedKey");
            f.config.setEnablePrimaryKeyUpdate(change);
            var t = f.create("keys", "-1", true, true);
            f.insert(t, 1, true);
            var update =
                    new TapUpdateRecordEvent()
                            .init()
                            .table("keys")
                            .after(Map.of("id", change ? 2 : 1, "pt", 2));
            if (!path.equals("afterOnly")) update.before(Map.of("id", 1, "pt", 1));
            long before = f.writer(t).emittedRows();
            f.write(t, update, true);
            long expected = path.equals("withBefore") ? 3L : 2L;
            assertEquals(expected, f.writer(t).emittedRows() - before);
            assertEquals(2, f.metrics.stats.totalRecords.get());
            assertEquals(1 + expected, f.metrics.stats.totalEmittedRows.get());
        }
    }

    private static void hold(CountDownLatch latch) {
        try {
            if (!latch.await(12, TimeUnit.SECONDS))
                throw new AssertionError("Timed out waiting for test release");
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static final class Control implements AutoCloseable, PaimonMetricsSink {
        final PaimonStopController stop = new PaimonStopController("abcdefgh", 20, 1, 30);
        final AtomicLong clock = new AtomicLong();
        final PaimonMicroBatchCoordinator batches = new PaimonMicroBatchCoordinator(10, 1);
        final AtomicInteger summaries = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final AtomicInteger reconciled = new AtomicInteger();
        final List<PaimonMetricEvent> events = new CopyOnWriteArrayList<>();
        final PaimonMetricsCoordinator c;
        final PaimonTableMetricsCollector table;
        final Thread thread;
        final ReentrantReadWriteLock lock;
        final AtomicInteger wip;
        final AtomicInteger reads = new AtomicInteger();
        volatile LongSupplier reportingClock = clock::get;

        Control() throws Exception {
            set(stop, "nanoClock", (LongSupplier) clock::get);
            c =
                    new PaimonMetricsCoordinator(
                            PaimonMetricsConfig.from(new PaimonConfig()),
                            "012345abcdef",
                            stop,
                            batches,
                            null,
                            () -> {
                                reads.incrementAndGet();
                                return reportingClock.getAsLong();
                            },
                            List.of(
                                    new PaimonMetricsSink() {
                                        public void onEvent(PaimonMetricEvent e) {
                                            Control.this.onEvent(e);
                                        }

                                        public void onReconcile(
                                                long version, List<RegisteredMetricEntry> live) {
                                            if (live.isEmpty()) reconciled.incrementAndGet();
                                        }

                                        public void close() {
                                            closed.incrementAndGet();
                                        }
                                    }));
            stop.onTerminal(c::onTerminalFreezeRequested);
            c.start();
            thread = field(c, "controlThread");
            lock = field(c, "lifecycleRwLock");
            wip = field(c, "lifecycleDrainWip");
            table =
                    c.openTable(
                            "db.t",
                            new TableMetricCapabilities(BucketMode.HASH_FIXED, true, false, 5));
            table.bound();
            table.install();
            stop.start();
        }

        public void onEvent(PaimonMetricEvent event) {
            events.add(event);
            if (event.type == EventType.SERVICE_STOP_SUMMARY) summaries.incrementAndGet();
        }

        void timeout() {
            clock.addAndGet(TimeUnit.SECONDS.toNanos(21));
            assertTrue(stop.expired());
            stop.retain(stop.timeoutFailure(), this);
        }

        @Override
        public void close() {
            stop.complete(null);
            c.onResourcesClosed();
            try {
                thread.join(3000);
                await(() -> closed.get() == 1);
                assertEquals(1, summaries.get());
                assertEquals(1, reconciled.get());
                assertEquals(0, wip.get());
                assertTrue((boolean) field(c, "resourcesClosed"));
                assertTrue(c.registry.snapshotActiveMetrics().live.isEmpty());
                assertFalse(thread.isAlive());
            } catch (Exception failure) {
                throw new AssertionError(failure);
            } finally {
                if (stop.isRetained()) {
                    try {
                        var release =
                                PaimonStopResources.class.getDeclaredMethod(
                                        "release", PaimonStopController.class);
                        release.setAccessible(true);
                        release.invoke(null, stop);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }
            }
        }
    }

    @Test
    void m15UnavailableGaugeDoesNotResetLastValidPreemptionBaseline() throws Exception {
        try (var f = new Control()) {
            AtomicLong count = new AtomicLong(18);
            f.table
                    .scope
                    .createTableMetricGroup("writerBuffer", "untrusted")
                    .gauge("bufferPreemptCount", count::get);
            for (long v : new long[] {18, -1, 19}) {
                count.set(v);
                f.clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
                f.table.recordBatch(true, 1, 0, 0, 1, 10);
            }
            assertEquals(1, f.c.stats.bufferPreemptTotal.get());
            assertEquals(1, f.table.rotate(f.clock.get()).bufferPreemptDelta);
            assertEquals(0, f.table.rotate(f.clock.get()).bufferPreemptDelta);
            f.batches.peekMetricsSnapshot("db.missing");
            assertTrue(((Map<?, ?>) field(f.batches, "tables")).isEmpty());
        }
    }

    @Test
    void m19AndM20LastAdmittedReaderTwoClosersAndLateFastRejection() throws Exception {
        try (Control f = new Control()) {
            CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
            var reader =
                    CompletableFuture.runAsync(
                            () ->
                                    f.c.admit(
                                            () -> {
                                                entered.countDown();
                                                hold(release);
                                                f.c.stats.totalRecords.incrementAndGet();
                                            }));
            try {
                hold(entered);
                CompletableFuture.runAsync(f::timeout).get(1, TimeUnit.SECONDS);
                await(() -> f.lock.hasQueuedThread(f.thread));
                assertTrue(f.stop.terminal().timedOut);
                assertNull(field(f.c, "terminalSummary"));
                CompletableFuture.runAsync(
                                () ->
                                        f.c.callback(
                                                PaimonMetricsCoordinator.CallbackResult.SUCCESS, 1))
                        .get(1, TimeUnit.SECONDS);
                assertEquals(0, f.c.stats.offsetCallbacksInvoked.get());
                CompletableFuture.allOf(
                                CompletableFuture.runAsync(f.c::onResourcesClosed),
                                CompletableFuture.runAsync(f.c::onResourcesClosed))
                        .get(1, TimeUnit.SECONDS);
                assertEquals(0, f.closed.get());
            } finally {
                release.countDown();
            }
            reader.get(2, TimeUnit.SECONDS);
            await(() -> f.summaries.get() == 1);
            assertEquals(
                    1L,
                    f.events.stream()
                            .filter(e -> e.type == EventType.SERVICE_STOP_SUMMARY)
                            .findFirst()
                            .orElseThrow()
                            .fields
                            .get("totalRecords"));
        }
    }

    @Test
    void m19PausedControlLoopAndRecoveryBeforeTerminal() throws Exception {
        try (Control f = new Control()) {
            Object tables = field(f.c, "tables");
            synchronized (tables) {
                f.c.notifyEarlierDeadline();
                await(() -> f.thread.getState() == Thread.State.BLOCKED);
                f.c.onResourcesClosed();
                assertEquals(0, f.closed.get());
                assertFalse(f.c.registry.snapshotActiveMetrics().live.isEmpty());
                CompletableFuture.runAsync(f::timeout).get(1, TimeUnit.SECONDS);
                assertNull(field(f.c, "terminalSummary"));
            }
            await(() -> f.closed.get() == 1);
        }
    }

    @Test
    void m19QueueLockCannotDelaySupervisorAndM20CloseDuringFinalWriteLock() throws Exception {
        try (Control f = new Control()) {
            Object dispatcher = field(f.c, "dispatcher");
            Object queueLock = field(field(dispatcher, "engine"), "mailboxLock");
            synchronized (queueLock) {
                CompletableFuture.runAsync(f::timeout).get(1, TimeUnit.SECONDS);
                await(() -> f.lock.isWriteLocked() && f.thread.getState() == Thread.State.BLOCKED);
                CompletableFuture.runAsync(f.c::onResourcesClosed).get(1, TimeUnit.SECONDS);
                assertEquals(0, f.closed.get());
            }
            await(() -> f.closed.get() == 1);
        }
    }

    @Test
    void m20RecoveryRequestBeforeTerminalDoesNotPrematurelyClose() throws Exception {
        try (Control f = new Control()) {
            f.c.onResourcesClosed();
            f.c.callback(PaimonMetricsCoordinator.CallbackResult.SUCCESS, 1);
            assertEquals(1, f.c.stats.offsetCallbacksInvoked.get());
            assertEquals(0, f.closed.get());
            assertNull(field(f.c, "terminalSummary"));
            f.stop.complete(null);
            f.stop.complete(new AssertionError("loser"));
            await(() -> f.closed.get() == 1);
        }
    }

    @Test
    void m19EarlierDeadlinesWakeParkedControlWithoutFurtherBusinessEventsAndInterruptDoesNotSpin()
            throws Exception {
        try (Control f = new Control()) {
            assertTrue(f.thread.isDaemon());
            assertNull(f.thread.getContextClassLoader());
            assertNull(f.thread.getThreadGroup().getParent().getParent());
            for (var deadline : List.of(f.table.commitDeadline, f.table.compactionDeadline)) {
                await(() -> f.thread.getState() == Thread.State.TIMED_WAITING);
                long delta = TimeUnit.SECONDS.toNanos(deadline == f.table.commitDeadline ? 10 : 30);
                CountDownLatch fired = new CountDownLatch(1);
                // Compress all but the last 60 ms of the 10s / 30s interval. One publication
                // must both wake a 180s park and re-park until the positive remaining delay
                // expires.
                long at = f.clock.addAndGet(delta);
                long start = System.nanoTime();
                long remaining = TimeUnit.MILLISECONDS.toNanos(60);
                f.reportingClock = () -> at - remaining + (System.nanoTime() - start);
                deadline.arm(at, fired::countDown);
                assertTrue(fired.await(1, TimeUnit.SECONDS));
                assertTrue(System.nanoTime() - start >= remaining);
            }
            await(() -> f.thread.getState() == Thread.State.TIMED_WAITING);
            int before = f.reads.get();
            f.thread.interrupt();
            await(
                    () ->
                            f.reads.get() > before
                                    && !f.thread.isInterrupted()
                                    && f.thread.getState() == Thread.State.TIMED_WAITING);
            int recovered = f.reads.get();
            Thread.sleep(50);
            assertTrue(f.reads.get() - recovered < 8);
            assertNull(field(f.c, "terminalSummary"));
        }
    }

    private static CompactTask task(Runnable body) {
        return new CompactTask(null) {
            protected CompactResult doCompact() {
                body.run();
                return new CompactResult(List.of(), List.of());
            }
        };
    }

    @Test
    void m19TaskBookkeepingUsesDirectHandlesWithoutSharedTaskIndex() throws Exception {
        // A can pause in busy.record() only after its earlier bookkeeping has completed.
        // Guard against a shared Map.remove() before that pause as well.
        for (var owner :
                List.of(
                        PaimonTableMetricsCollector.class,
                        ActiveCompactionTask.class,
                        CompactionMetricsPolicy.class)) {
            for (var member : owner.getDeclaredFields())
                assertFalse(Map.class.isAssignableFrom(member.getType()), member::toString);
        }
        try (Control f = new Control()) {
            // IDs are descriptive only. Even a duplicate must not alias the two handles.
            var a = (ActiveCompactionTask) f.table.onSubmitted(1, 0);
            var b = (ActiveCompactionTask) f.table.onSubmitted(1, 1);
            assertNotSame(a, b);
            f.table.onStarted(1, a, 2);
            assertSame(a, f.table.runningTask.get());
            f.table.onTerminal(
                    1, b, CompactionOutcome.CANCELLED_BEFORE_START, 3, 0, 0, 0, 0, 0, null, null);
            assertEquals(ActiveCompactionTask.FINALIZED, b.state.get());
            assertEquals(ActiveCompactionTask.RUNNING, a.state.get());
            assertEquals(0, f.table.waitingTasks.get());
            f.table.onTerminal(1, a, CompactionOutcome.COMPLETED, 4, 0, 0, 0, 0, 0, null, null);
            assertEquals(ActiveCompactionTask.FINALIZED, a.state.get());
            assertEquals(0, f.table.runningTasks.get());
            assertNull(f.table.runningTask.get());
        }
    }

    @Test
    void m19OriginalSameBucketABQueuedCancellation() throws Exception {
        compete(false);
    }

    @Test
    void m19ThreeWayWorkerAFinalizesWhileCloseCRegistersAndSupervisorCancelsB() throws Exception {
        compete(true);
    }

    private void compete(boolean threeWay) throws Exception {
        try (Control f = new Control()) {
            var lifecycle = PaimonCompactionLifecycle.forTable("db.t", f.table);
            var executor = (PaimonCompactionExecutor) lifecycle.compactionExecutor();
            var attempt = f.stop.beginFinal("db.t", 1, lifecycle);
            assertFalse(attempt.hasInitialPrepareBudget());
            CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
            Object busy = field(f.table, "busy");
            try {
                var a =
                        executor.submit(
                                task(
                                        () -> {
                                            entered.countDown();
                                            hold(release);
                                        }));
                hold(entered);
                assertEquals(1, f.table.runningTasks.get());
                // 1 and 17 formerly collided in a 16-slot Long-key map.
                if (!threeWay) set(executor, "nextTaskId", 16L);
                var b = executor.submit(task(() -> fail("B must not run")));
                synchronized (busy) {
                    release.countDown();
                    a.get(2, TimeUnit.SECONDS);
                    await(
                            () ->
                                    f.table.runningTasks.get() == 0
                                            && executor.outstandingCount() == 1);
                    // Only A is paused, in lock-external terminal bookkeeping. C releases
                    // controlLock.
                    if (threeWay) {
                        set(executor, "nextTaskId", 16L);
                        CompletableFuture.runAsync(
                                        () -> executor.submit(task(() -> fail("C must not run"))))
                                .get(1, TimeUnit.SECONDS);
                    }
                    assertEquals(threeWay ? 2 : 1, f.table.waitingTasks.get());
                    CompletableFuture.runAsync(
                                    () -> {
                                        f.stop.pollCancellation().requestCancellation();
                                        f.timeout();
                                    })
                            .get(1, TimeUnit.SECONDS);
                    assertTrue(b.isCancelled());
                    assertEquals(0, f.table.waitingTasks.get());
                    assertTrue(f.stop.terminal().timedOut);
                }
                assertTrue(executor.awaitTermination(3, TimeUnit.SECONDS));
                assertEquals(0, f.table.runningTasks.get());
                assertEquals(0, f.c.stats.compactionsCompleted.get());
                assertNull(f.table.runningTask.get());
            } finally {
                release.countDown();
                executor.shutdown();
            }
        }
    }

    @Test
    void dequeuedCancelledBeforeCallableOnlyReleasesWaitingCountEvenAfterFreeze() throws Exception {
        try (Control f = new Control()) {
            var lifecycle = PaimonCompactionLifecycle.forTable("db.t", f.table);
            var executor = (PaimonCompactionExecutor) lifecycle.compactionExecutor();
            f.stop.beginFinal("db.t", 0, lifecycle);
            ThreadPoolExecutor delegate = field(executor, "delegate");
            CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
            delegate.setThreadFactory(
                    worker ->
                            new Thread(
                                    () -> {
                                        entered.countDown();
                                        hold(release);
                                        worker.run();
                                    }));
            AtomicBoolean called = new AtomicBoolean();
            try {
                var future = executor.submit(task(() -> called.set(true)));
                hold(entered);
                assertTrue(delegate.getQueue().isEmpty());
                f.stop.pollCancellation().requestCancellation();
                assertTrue(future.isCancelled());
                f.timeout();
                assertEquals(1, f.table.waitingTasks.get());
                assertSame(f.table, field(executor, "observer"));
            } finally {
                release.countDown();
                executor.shutdown();
            }
            assertTrue(executor.awaitTermination(3, TimeUnit.SECONDS));
            assertFalse(called.get());
            assertEquals(0, f.table.waitingTasks.get());
            assertEquals(0, f.table.runningTasks.get());
            assertNull(f.table.runningTask.get());
            assertSame(PaimonCompactionObserver.NOOP, field(executor, "observer"));
        }
    }

    @Test
    void m26BudgetExpiresAtSecondAdmissionBeforeConsumerEntry() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        Local f = new Local(temp, true, ignored -> calls.incrementAndGet());
        AtomicLong stopClock = new AtomicLong();
        set(f.stop, "nanoClock", (LongSupplier) stopClock::get);
        PaimonMicroBatchCoordinator batches = field(f.service, "microBatchCoordinator");
        var observed = spy(batches);
        set(f.service, "microBatchCoordinator", observed);
        doAnswer(
                        invocation -> {
                            Object result = invocation.callRealMethod();
                            // The first checkAction already passed. Expire only the subsequent
                            // run() admission, without freezing the metrics coordinator.
                            f.stop.start();
                            stopClock.addAndGet(f.stop.remainingNanos());
                            return result;
                        })
                .when(observed)
                .markConsumerStarted(any());
        try {
            assertThrows(
                    PaimonStopController.StopTimeoutException.class,
                    () -> f.service.processHeartbeat(heartbeat()));
            verify(observed).markConsumerStarted(any());
            assertFalse(f.stop.isFinished());
            assertEquals(0, calls.get());
            var stats = f.metrics.stats;
            assertEquals(0, stats.offsetCallbacksInvoked.get());
            assertEquals(0, stats.offsetCallbacksFailed.get());
            assertEquals(0, stats.offsetCallbacksSucceeded.get());
            assertEquals(0, stats.offsetCallbackPublishFailed.get());
            PaimonDualHistogram latency = field(f.metrics, "callbackLatency");
            assertEquals(0, latency.getCount());
        } finally {
            f.stop.retain(f.stop.timeoutFailure(), f.service);
            var recover = f.service.getClass().getDeclaredMethod("recoverRetainedResources");
            recover.setAccessible(true);
            recover.invoke(f.service);
            await(() -> f.metrics.registry.snapshotActiveMetrics().live.isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "failed", "publish_failed"})
    void m26CallbackResultsAreCountedOncePerLaneAcrossTwoTables(String outcome) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        RuntimeException failure = new IllegalStateException(outcome);
        Local f =
                new Local(
                        temp,
                        true,
                        value -> {
                            calls.incrementAndGet();
                            if (outcome.equals("failed")) throw failure;
                        });
        try {
            f.insert(f.create("left_table", "2", false, true), 1, true);
            f.insert(f.create("right_table", "2", false, true), 2, true);
            PaimonMicroBatchCoordinator batches = field(f.service, "microBatchCoordinator");
            PaimonMicroBatchCoordinator observed = spy(batches);
            set(f.service, "microBatchCoordinator", observed);
            if (outcome.equals("publish_failed")) {
                doThrow(failure).when(observed).completeCallback(any(), same(f.stop));
            }
            if (outcome.equals("success")) f.service.processHeartbeat(heartbeat());
            else
                assertSame(
                        failure,
                        assertThrows(
                                IllegalStateException.class,
                                () -> f.service.processHeartbeat(heartbeat())));
            var reservation =
                    org.mockito.ArgumentCaptor.forClass(
                            PaimonMicroBatchCoordinator.CallbackReservation.class);
            verify(observed).markConsumerStarted(reservation.capture());
            assertEquals(2, reservation.getValue().requiredGenerationByTable().size());
            assertEquals(1, calls.get());
            assertEquals(1, f.metrics.stats.offsetCallbacksInvoked.get());
            assertEquals(
                    outcome.equals("failed") ? 1 : 0, f.metrics.stats.offsetCallbacksFailed.get());
            assertEquals(
                    outcome.equals("publish_failed") ? 1 : 0,
                    f.metrics.stats.offsetCallbackPublishFailed.get());
            assertEquals(
                    outcome.equals("success") ? 1 : 0,
                    f.metrics.stats.offsetCallbacksSucceeded.get());
            f.tick();
            var fields = f.first(EventType.SERVICE_HEARTBEAT).fields;
            assertEquals(
                    f.metrics.stats.offsetCallbacksSucceeded.get(),
                    fields.get("offsetCallbacksSucceeded"));
            assertEquals(
                    f.metrics.stats.offsetCallbacksFailed.get(),
                    fields.get("offsetCallbacksFailed"));
            assertEquals(
                    f.metrics.stats.offsetCallbackPublishFailed.get(),
                    fields.get("offsetCallbackPublishFailed"));
        } finally {
            try {
                f.close();
            } catch (IllegalStateException e) {
                assertSame(failure, e);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void m26FreezeAfterPublicationOrDuringCallbackRejectsLateAccounting(boolean published)
            throws Exception {
        CountDownLatch paused = new CountDownLatch(1), release = new CountDownLatch(1);
        Local f =
                new Local(
                        temp,
                        true,
                        value -> {
                            if (!published) {
                                paused.countDown();
                                hold(release);
                            }
                        });
        PaimonMicroBatchCoordinator batches = field(f.service, "microBatchCoordinator");
        PaimonMicroBatchCoordinator observed = spy(batches);
        set(f.service, "microBatchCoordinator", observed);
        if (published) {
            doAnswer(
                            invocation -> {
                                Object result = invocation.callRealMethod();
                                paused.countDown();
                                hold(release);
                                return result;
                            })
                    .when(observed)
                    .completeCallback(any(), same(f.stop));
        }
        var work =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                f.service.processHeartbeat(heartbeat());
                                return null;
                            } catch (Throwable failure) {
                                return failure;
                            }
                        });
        try {
            hold(paused);
            assertEquals(!published, observed.hasInFlight("source"));
            f.stop.start();
            f.stop.retain(f.stop.timeoutFailure(), f.service);
            await(() -> f.events.stream().anyMatch(e -> e.type == EventType.SERVICE_STOP_SUMMARY));
            release.countDown();
            Throwable late = work.get(3, TimeUnit.SECONDS);
            if (published) assertNull(late);
            else assertTrue(late instanceof PaimonStopController.FrozenException);
            assertEquals(0, f.metrics.stats.offsetCallbacksInvoked.get());
            assertEquals(
                    0L,
                    f.first(EventType.SERVICE_STOP_SUMMARY).fields.get("offsetCallbacksInvoked"));
            assertEquals(!published, observed.hasInFlight("source"));
        } finally {
            release.countDown();
            work.get(3, TimeUnit.SECONDS);
            var recover = f.service.getClass().getDeclaredMethod("recoverRetainedResources");
            recover.setAccessible(true);
            recover.invoke(f.service);
            await(() -> f.metrics.registry.snapshotActiveMetrics().live.isEmpty());
            assertEquals(1, f.events(EventType.SERVICE_STOP_SUMMARY).size());
            assertEquals(1, f.events(EventType.DIAGNOSTIC_FAILURE).size());
            assertEquals(2, f.events.size());
        }
    }

    @Test
    void terminalHookRunsOnceOutsideGateAfterLatchEvenIfItThrows() throws Exception {
        PaimonStopController stop = new PaimonStopController("winner", 100, 10, 5);
        Object gate = field(stop, "gate");
        CountDownLatch completed = field(stop, "completed");
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean ordered = new AtomicBoolean();
        stop.onTerminal(
                t -> {
                    calls.incrementAndGet();
                    ordered.set(
                            !Thread.holdsLock(gate)
                                    && completed.getCount() == 0
                                    && t == stop.terminal()
                                    && stop.isFinished());
                    throw new AssertionError("observer");
                });
        stop.start();
        assertTrue(stop.beginFinal("db.t", 1, null).hasInitialPrepareBudget());
        CompletableFuture.allOf(
                        CompletableFuture.runAsync(() -> stop.complete(null)),
                        CompletableFuture.runAsync(() -> stop.complete(null)))
                .get(2, TimeUnit.SECONDS);
        assertEquals(1, calls.get());
        assertTrue(ordered.get());
        assertNull(stop.failure());
        assertNull(field(stop, "terminalListener"));
    }

    @Test
    void rejectedSubmissionRollsBackExactlyOnceWithoutChangingAudit() throws Exception {
        try (Control f = new Control()) {
            var executor = new PaimonCompactionExecutor("db.t", f.table);
            executor.shutdown();
            var cause =
                    assertThrows(
                            RejectedExecutionException.class,
                            () -> executor.submit(task(() -> fail("rejected"))));
            assertSame(
                    cause, assertThrows(IllegalStateException.class, executor::audit).getCause());
            assertEquals(0, f.table.waitingTasks.get());
            var handle = f.table.onSubmitted(2, Long.MIN_VALUE);
            f.table.onSubmissionRolledBack(2, handle);
            f.table.onSubmissionRolledBack(2, handle);
            assertEquals(0, f.table.waitingTasks.get());
            assertEquals(0, f.table.runningTasks.get());
        }
    }

    @Test
    void subMillisecondBatchAndCallbackPrecisionInHistograms() throws Exception {
        AtomicReference<AtomicLong> clockRef = new AtomicReference<>();
        try (Local f =
                new Local(
                        temp,
                        true,
                        ignored -> {
                            AtomicLong c = clockRef.get();
                            if (c != null) c.addAndGet(1_500_000L);
                        })) {
            clockRef.set(f.clock);
            var t = f.create("subms", "2", false, true);
            f.insert(t, 1, false);
            var realCtx = f.writer(t);
            var spyCtx = spy(realCtx);
            doAnswer(
                            inv -> {
                                f.clock.addAndGet(500_000L);
                                return inv.callRealMethod();
                            })
                    .when(spyCtx)
                    .write(any());
            f.writers.put("default.subms", spyCtx);
            try {
                for (int i = 2; i <= 11; i++) {
                    f.insert(t, i, false);
                }
            } finally {
                f.writers.put("default.subms", realCtx);
            }
            f.service.processHeartbeat(heartbeat());

            HistogramSnapshot writeSnap =
                    f.metrics.registry.snapshotActiveMetrics().live.stream()
                            .filter(
                                    e ->
                                            e.descriptor()
                                                    .name()
                                                    .endsWith("write_batch_duration_seconds"))
                            .map(e -> ((ReadOnlyHistogram) e.metric()).snapshot())
                            .findFirst()
                            .orElseThrow();
            assertEquals(11, writeSnap.count());
            assertEquals(0.005, writeSnap.sumSeconds(), 1e-9);
            assertEquals(11, writeSnap.cumulativeBucketCounts()[0]);

            HistogramSnapshot cbSnap =
                    f.metrics.registry.snapshotActiveMetrics().live.stream()
                            .filter(
                                    e ->
                                            e.descriptor()
                                                    .name()
                                                    .endsWith("offset_callback_duration_seconds"))
                            .map(e -> ((ReadOnlyHistogram) e.metric()).snapshot())
                            .findFirst()
                            .orElseThrow();
            assertEquals(1, cbSnap.count());
            assertEquals(0.0015, cbSnap.sumSeconds(), 1e-9);
            assertEquals(0, cbSnap.cumulativeBucketCounts()[0]);
            assertEquals(1, cbSnap.cumulativeBucketCounts()[1]);
        }
    }

    @Test
    void lazyMicrobatchGaugesAvoidPerBatchPeekAndReturnZeroAfterClose() throws Exception {
        ReadOnlyGauge bufferedGauge;
        ReadOnlyGauge accumulatedGauge;
        try (Control f = new Control()) {
            PaimonMicroBatchCoordinator spied = spy(f.batches);
            set(f.c, "batches", spied);
            for (int i = 0; i < 10; i++) {
                f.table.recordBatchNanos(true, 1, 0, 0, 1, 200_000L);
            }
            verify(spied, never()).peekMetricsSnapshot(anyString());

            spied.acceptCdc("db.t", 7, Set.of("lane1"), 100L);
            bufferedGauge =
                    f.c.registry.snapshotActiveMetrics().live.stream()
                            .filter(
                                    e ->
                                            e.descriptor()
                                                    .name()
                                                    .endsWith("microbatch_buffered_records"))
                            .map(e -> (ReadOnlyGauge) e.metric())
                            .findFirst()
                            .orElseThrow();
            accumulatedGauge =
                    f.c.registry.snapshotActiveMetrics().live.stream()
                            .filter(
                                    e ->
                                            e.descriptor()
                                                    .name()
                                                    .endsWith("microbatch_accumulated_records"))
                            .map(e -> (ReadOnlyGauge) e.metric())
                            .findFirst()
                            .orElseThrow();
            assertEquals(7.0, bufferedGauge.getDoubleValue());
            assertEquals(7.0, accumulatedGauge.getDoubleValue());
        }
        assertEquals(0.0, bufferedGauge.getDoubleValue());
        assertEquals(0.0, accumulatedGauge.getDoubleValue());
    }

    @Test
    void writeHeartbeatEmitsCompactionAndLevel0FieldsOnlyWhenCompactionActive() throws Exception {
        try (Control f = new Control()) {
            AtomicLong level0 = new AtomicLong(12);
            f.table
                    .scope
                    .createMetricGroup("compaction", Map.of())
                    .gauge("maxLevel0FileCount", level0::get);
            f.table.recordBatch(true, 1, 0, 0, 1, 5);
            // Drain the first window with records > 0 and no compaction activity.
            f.clock.addAndGet(TimeUnit.SECONDS.toNanos(180));
            f.c.notifyEarlierDeadline();
            await(() -> f.events.stream().anyMatch(e -> e.type == EventType.WRITE_HEARTBEAT));
            var noCompaction =
                    f.events.stream()
                            .filter(e -> e.type == EventType.WRITE_HEARTBEAT)
                            .findFirst()
                            .orElseThrow();
            assertEquals(1L, noCompaction.fields.get("records"));
            for (String k :
                    List.of(
                            "compactionsInWindow",
                            "waitingTasks",
                            "runningTasks",
                            "threadBusyPct",
                            "maxLevel0Files")) {
                assertFalse(noCompaction.fields.containsKey(k), k);
            }

            // Compaction-only active window (records == 0, buffered == 0) with fresh level0.
            long t1 = f.clock.get();
            Object done = f.table.onSubmitted(1, t1);
            f.table.onStarted(1, done, t1);
            f.table.onTerminal(
                    1,
                    done,
                    CompactionOutcome.COMPLETED,
                    t1 + TimeUnit.SECONDS.toNanos(15),
                    15_000L,
                    2,
                    1,
                    100L,
                    50L,
                    null,
                    null);
            Object running = f.table.onSubmitted(2, t1 + TimeUnit.SECONDS.toNanos(15));
            f.table.onStarted(2, running, t1 + TimeUnit.SECONDS.toNanos(15));
            Object waiting = f.table.onSubmitted(3, t1 + TimeUnit.SECONDS.toNanos(20));

            f.clock.addAndGet(TimeUnit.SECONDS.toNanos(180));
            f.c.notifyEarlierDeadline();
            await(
                    () ->
                            f.events.stream()
                                            .filter(e -> e.type == EventType.WRITE_HEARTBEAT)
                                            .count()
                                    == 2);
            var compactionOnly =
                    f.events.stream()
                            .filter(e -> e.type == EventType.WRITE_HEARTBEAT)
                            .skip(1)
                            .findFirst()
                            .orElseThrow();
            assertEquals(0L, compactionOnly.fields.get("records"));
            assertEquals(1L, compactionOnly.fields.get("compactionsInWindow"));
            assertEquals(1L, compactionOnly.fields.get("waitingTasks"));
            assertEquals(1L, compactionOnly.fields.get("runningTasks"));
            assertEquals(100.0, (double) compactionOnly.fields.get("threadBusyPct"), 1e-6);
            assertEquals(12L, compactionOnly.fields.get("maxLevel0Files"));

            // Advance past staleness (> 600s since t=0 sample) while compaction still running:
            // compaction fields remain present, stale maxLevel0Files is omitted.
            f.clock.addAndGet(TimeUnit.SECONDS.toNanos(450));
            f.c.notifyEarlierDeadline();
            await(
                    () ->
                            f.events.stream()
                                            .filter(e -> e.type == EventType.WRITE_HEARTBEAT)
                                            .count()
                                    == 3);
            var staleLevel0 =
                    f.events.stream()
                            .filter(e -> e.type == EventType.WRITE_HEARTBEAT)
                            .skip(2)
                            .findFirst()
                            .orElseThrow();
            assertEquals(0L, staleLevel0.fields.get("compactionsInWindow"));
            assertEquals(1L, staleLevel0.fields.get("runningTasks"));
            assertFalse(staleLevel0.fields.containsKey("maxLevel0Files"));

            f.table.onSubmissionRolledBack(3, waiting);
            f.table.onTerminal(
                    2, running, CompactionOutcome.COMPLETED, f.clock.get(), 1, 0, 0, 0, 0, null,
                    null);
        }
    }
}
