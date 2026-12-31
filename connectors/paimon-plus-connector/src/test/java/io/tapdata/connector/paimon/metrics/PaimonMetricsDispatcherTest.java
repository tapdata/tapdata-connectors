package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.LogMetricsSinkTest.event;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.field;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import io.tapdata.entity.logger.Log;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;

class PaimonMetricsDispatcherTest {
    final PaimonMetricsConfig config = PaimonMetricsConfig.from(new PaimonConfig());
    final ServiceLifetimeStats stats = new ServiceLifetimeStats(0);
    final PaimonMetricsRegistry registry =
            new PaimonMetricsRegistry("abcdefgh", "012345abcdef", config, stats);
    final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch entered = new CountDownLatch(1);
    final PaimonMetricEvent regular = event(EventType.WRITE_HEARTBEAT, "INFO", Map.of());
    PaimonMetricsDispatcher output;

    static void await(BooleanSupplier done) throws Exception {
        long start = System.nanoTime();
        while (!done.getAsBoolean() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5))
            Thread.sleep(2);
        assertTrue(done.getAsBoolean());
    }

    void block() {
        entered.countDown();
        try {
            release.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    void start(Log log, PaimonMetricsSink engine, PaimonMetricsSink... sinks) {
        output =
                new PaimonMetricsDispatcher(
                        config,
                        stats,
                        log,
                        registry::snapshotActiveMetrics,
                        List.of(sinks),
                        engine,
                        80,
                        10);
        registry.bind(output);
    }

    @AfterEach
    void cleanup() {
        release.countDown();
        registry.close();
        if (output != null) output.close();
    }

    @Test
    void blockedEngineIsBoundedOtherSinkRunsAndIdleWorkerExits() throws Exception {
        AtomicReference<Thread> worker = new AtomicReference<>();
        AtomicReference<Thread> other = new AtomicReference<>();
        AtomicLong delivered = new AtomicLong();
        start(
                null,
                e -> {
                    worker.set(Thread.currentThread());
                    block();
                },
                e -> {
                    other.set(Thread.currentThread());
                    delivered.incrementAndGet();
                });
        output.publish(regular);
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        for (int i = 0; i < 1034; i++) output.publish(regular);
        assertEquals(10, stats.droppedEngineEvents.get());
        await(() -> delivered.get() + stats.sinkDroppedEvents.get() == 1035);
        assertNull(worker.get().getContextClassLoader());
        assertNull(other.get().getContextClassLoader());
        assertNull(worker.get().getThreadGroup().getParent().getParent());
        await(() -> !other.get().isAlive());
        assertTrue(worker.get().isAlive());
        release.countDown();
        await(() -> !worker.get().isAlive());
    }

    @ParameterizedTest
    @ValueSource(strings = {"initial", "restart", "close", "nullThread", "startFailure"})
    void workerCreationNeverHoldsMailboxOrBlocksProducerAndRetriesWithoutTraffic(String phase)
            throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        var steps = sink.steps;
        List<?> boxes = field(output, "mailboxes");
        Object lock = field(boxes.get(0), "mailboxLock");
        ThreadPoolExecutor pool = field(boxes.get(0), "executor");
        if (phase.equals("restart")) {
            output.publish(regular);
            await(() -> steps.size() == 1 && pool.getPoolSize() == 0);
            steps.clear();
        }
        AtomicBoolean held = new AtomicBoolean();
        AtomicInteger starts = new AtomicInteger();
        ThreadFactory factory = pool.getThreadFactory();
        pool.setThreadFactory(
                work -> {
                    if (Thread.holdsLock(lock)) held.set(true);
                    if (starts.incrementAndGet() == 1) {
                        block();
                        if (phase.equals("nullThread")) return null;
                        if (phase.equals("startFailure")) {
                            return new Thread(work) {
                                @Override
                                public synchronized void start() {
                                    if (Thread.holdsLock(lock)) held.set(true);
                                    throw new SecurityException("transient start failure");
                                }
                            };
                        }
                        throw new SecurityException("transient launch failure");
                    }
                    return factory.newThread(work);
                });
        boolean closing = !phase.equals("initial") && !phase.equals("restart");
        var caller =
                CompletableFuture.runAsync(
                        () -> {
                            if (closing) output.close();
                            else output.publish(regular);
                        });
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertFalse(held.get());
            caller.get(1, TimeUnit.SECONDS);
            if (!closing) output.publish(regular);
            output.close();
        } finally {
            release.countDown();
        }
        await(() -> steps.contains("close"));
        assertEquals(
                closing
                        ? List.of("sync0", "close")
                        : List.of("WRITE_HEARTBEAT", "WRITE_HEARTBEAT", "sync0", "close"),
                steps);
        assertEquals(2, starts.get());
        assertEquals(1, stats.metricsInternalErrors.get());
        assertFalse(held.get());
        assertTerminated(boxes.get(0));
        assertTerminated(field(output, "engine"));
        assertTerminated(field(output, "task"));
    }

    static ScheduledThreadPoolExecutor launcher(Object channel) throws Exception {
        return field(channel, "launcher");
    }

    static void assertTerminated(Object channel) throws Exception {
        ThreadPoolExecutor pool = field(channel, "executor");
        assertTrue(pool.awaitTermination(2, TimeUnit.SECONDS));
        assertTrue(launcher(channel).awaitTermination(2, TimeUnit.SECONDS));
    }

    static class RecordingSink implements PaimonMetricsSink {
        final List<String> steps = new CopyOnWriteArrayList<>();
        Thread reconciler;
        Thread closer;

        public void onEvent(PaimonMetricEvent event) {
            steps.add(event.type.name());
        }

        public void onReconcile(long version, List<RegisteredMetricEntry> live) {
            reconciler = Thread.currentThread();
            steps.add("sync" + live.size());
        }

        public void close() {
            closer = Thread.currentThread();
            steps.add("close");
        }
    }

    @Test
    void slowLiveWorkerKeepsItsQueuedDrainAcrossConfirmations() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        var launcher = launcher(box);
        ThreadPoolExecutor pool = field(box, "executor");
        ThreadFactory factory = pool.getThreadFactory();
        pool.setThreadFactory(
                work ->
                        factory.newThread(
                                () -> {
                                    block(); // Live, but has not yet polled the work queue.
                                    work.run();
                                }));
        try {
            output.publish(regular);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            var queued = pool.getQueue().element();
            // The only launcher tasks are the initial launch and subsequent confirmations.
            await(() -> launcher.getCompletedTaskCount() >= 5);
            assertEquals(1, pool.getPoolSize());
            assertEquals(0, stats.metricsInternalErrors.get());
            assertSame(queued, pool.getQueue().element());
            output.close();
        } finally {
            release.countDown();
        }
        assertTerminated(box);
        assertEquals(List.of("WRITE_HEARTBEAT", "sync0", "close"), sink.steps);
        assertEquals(0, stats.metricsInternalErrors.get());
    }

    @Test
    void replacementDequeuingBeforeRemoveKeepsOnlyOriginalCloseDrain() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        var launcher = launcher(box);
        ThreadPoolExecutor original = field(box, "executor");
        var dequeued = new CountDownLatch(1);
        var confirmed = new CountDownLatch(1);
        var submissions = new AtomicInteger();
        var missedRemovals = new AtomicInteger();
        var workerFailure = new AtomicReference<Throwable>();
        // Model the gap between worker exit and replacement registration. The first
        // execute leaves a real queued Drain and no live worker for confirm() to see.
        var pool =
                new ThreadPoolExecutor(
                        0, 1, 80, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1), r -> null) {
                    @Override
                    public void execute(Runnable task) {
                        submissions.incrementAndGet();
                        super.execute(task);
                    }

                    @Override
                    public boolean remove(Runnable task) {
                        setThreadFactory(original.getThreadFactory());
                        setCorePoolSize(1);
                        await(dequeued);
                        boolean removed = super.remove(task);
                        if (!removed) missedRemovals.incrementAndGet();
                        // The launcher runs this marker after confirm() and any duplicate launch.
                        launcher.execute(confirmed::countDown);
                        return removed;
                    }

                    @Override
                    protected void beforeExecute(Thread thread, Runnable task) {
                        dequeued.countDown();
                        await(confirmed);
                    }

                    @Override
                    protected void afterExecute(Runnable task, Throwable failure) {
                        if (failure != null) workerFailure.compareAndSet(null, failure);
                    }
                };
        try {
            PaimonMetricsRegistryTest.set(box, "executor", pool);
            original.shutdown();
            registry.close();
            output.close();
            assertTerminated(box);
            assertTerminated(field(output, "engine"));
            assertTerminated(field(output, "task"));
            assertEquals(1, missedRemovals.get());
            assertAll(
                    () -> assertEquals(1, submissions.get()),
                    () -> assertEquals(1, pool.getCompletedTaskCount()),
                    () -> assertNull(workerFailure.get()),
                    () -> assertEquals(0, stats.metricsInternalErrors.get()),
                    () -> assertEquals(0, stats.sinkFailures.get()),
                    () -> assertEquals(List.of("sync0", "close"), sink.steps));
        } finally {
            confirmed.countDown();
            pool.shutdownNow();
            launcher.shutdownNow();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(3, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static final class TwoHopRejection extends InheritableThreadLocal<Integer> {
        final Map<Thread, AtomicInteger> rejected = new ConcurrentHashMap<>();

        @Override
        protected Integer childValue(Integer hop) {
            if (hop == 0) return 1;
            rejected.computeIfAbsent(Thread.currentThread(), t -> new AtomicInteger())
                    .incrementAndGet();
            throw new SecurityException("launcher cannot create worker");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SUCCESS", "FAILED_RETAINED"})
    void twoHopRejectionAtInitCannotStrandTerminalLogs(String outcome) throws Exception {
        var engine = new RecordingSink();
        var log = mock(Log.class);
        var poison = new TwoHopRejection();
        poison.set(0);
        try {
            start(log, engine);
        } finally {
            poison.remove();
        }

        var summary = event(EventType.SERVICE_STOP_SUMMARY, "INFO", Map.of("outcome", outcome));
        List<Object> channels = List.of(field(output, "engine"), field(output, "task"));
        try {
            // Hold both launchers until closing is visible, so every rejection is a close attempt.
            for (Object channel : channels) launcher(channel).execute(this::block);
            output.publish(summary);
            if ("FAILED_RETAINED".equals(outcome)) output.onTerminalFrozen();
            else output.close();
            release.countDown();

            for (Object channel : channels) {
                assertTerminated(channel);
                ThreadPoolExecutor executor = field(channel, "executor");
                for (var pool : List.of(launcher(channel), executor)) {
                    assertEquals(0, pool.getPoolSize());
                    assertTrue(pool.getQueue().isEmpty());
                }
                Deque<?> queue = field(channel, "queue");
                assertTrue(queue.isEmpty());
                assertNull(field(channel, "activeDrain"));
                assertNull(field(channel, "sink"));
            }
            assertEquals(2, poison.rejected.size());
            for (Thread thread : poison.rejected.keySet()) {
                thread.join(2000);
                assertFalse(thread.isAlive());
                assertEquals(3, poison.rejected.get(thread).get());
            }
            assertEquals(6, stats.metricsInternalErrors.get());
            assertEquals(List.of("SERVICE_STOP_SUMMARY", "close"), engine.steps);
            verify(log).info(LogMetricsSink.format(summary));
        } finally {
            release.countDown();
            for (Object channel : channels) {
                launcher(channel).shutdownNow();
                ThreadPoolExecutor executor = field(channel, "executor");
                executor.shutdownNow();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void twoHopRejectionAtInitCannotStrandRetainedMailbox(boolean failingReconcile)
            throws Exception {
        var liveReconciles = new AtomicInteger();
        var sink =
                new RecordingSink() {
                    @Override
                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        if (live.isEmpty()) super.onReconcile(version, live);
                        else liveReconciles.incrementAndGet();
                        if (failingReconcile) throw new IllegalStateException("reconcile failed");
                    }
                };
        var log = mock(Log.class);
        var engine = new RecordingSink();
        var stop = new PaimonStopController("abcdefgh", 20, 1, 30);
        var poison = new TwoHopRejection();
        PaimonMetricsCoordinator coordinator;
        poison.set(0);
        try {
            coordinator =
                    new PaimonMetricsCoordinator(
                            config,
                            "012345abcdef",
                            stop,
                            new PaimonMicroBatchCoordinator(10, 1),
                            log,
                            System::nanoTime,
                            List.of(sink));
        } finally {
            poison.remove();
        }
        try {
            PaimonMetricsDispatcher dispatcher = field(coordinator, "dispatcher");
            List<?> boxes = field(dispatcher, "mailboxes");
            Object box = boxes.get(0);
            Thread closer = field(box, "closeThread");
            Object engineChannel = field(dispatcher, "engine");
            PaimonMetricsRegistryTest.set(engineChannel, "sink", engine);
            var channels = List.of(engineChannel, field(dispatcher, "task"), box);
            var launchers = new ArrayList<Thread>();
            // Hold all launches until the summary is queued and the terminal freeze is visible.
            for (Object channel : channels) {
                var launcher = launcher(channel);
                launchers.add(launcher.submit(Thread::currentThread).get(2, TimeUnit.SECONDS));
                launcher.execute(this::block);
            }
            stop.onTerminal(coordinator::onTerminalFreezeRequested);
            coordinator.start();
            Thread control = field(coordinator, "controlThread");
            if (failingReconcile) {
                // A lifecycle version gap requires a snapshot before resources close.
                long version = coordinator.registry.snapshotActiveMetrics().snapshotVersion;
                dispatcher.lifecycle(version + 2, ignored -> {});
            }
            stop.start();
            stop.retain(stop.timeoutFailure(), this);
            control.join(2000);
            assertFalse(control.isAlive());
            PaimonMetricEvent summary = field(coordinator, "terminalSummary");
            assertEquals("FAILED_RETAINED", summary.fields.get("outcome"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            release.countDown();
            for (Thread thread : launchers) {
                TimeUnit.NANOSECONDS.timedJoin(thread, deadline - System.nanoTime());
                assertFalse(thread.isAlive(), thread.getName());
                assertEquals(3, poison.rejected.get(thread).get());
            }
            for (Object channel : channels) {
                ThreadPoolExecutor executor = field(channel, "executor");
                assertEquals(60_000, executor.getKeepAliveTime(TimeUnit.MILLISECONDS));
                assertEquals(channel != box, executor.isShutdown());
                for (var pool : List.of(launcher(channel), executor)) {
                    assertEquals(0, pool.getPoolSize());
                    assertTrue(pool.getQueue().isEmpty());
                }
                assertNull(field(channel, "activeDrain"));
            }
            assertEquals(9, coordinator.stats.metricsInternalErrors.get());
            assertEquals(
                    List.of("DIAGNOSTIC_FAILURE", "SERVICE_STOP_SUMMARY", "close"), engine.steps);
            verify(log).info(LogMetricsSink.format(summary));
            assertEquals(Thread.State.NEW, closer.getState());
            assertFalse((boolean) field(box, "closing"));
            assertEquals(failingReconcile, (boolean) field(box, "needsReconcile"));
            assertEquals(failingReconcile ? 3 : 0, liveReconciles.get());
            assertEquals(failingReconcile ? 3 : 0, coordinator.stats.sinkFailures.get());
            assertEquals(List.of("DIAGNOSTIC_FAILURE", "SERVICE_STOP_SUMMARY"), sink.steps);

            coordinator.onResourcesClosed();
            closer.join(2000);
            assertEquals(Thread.State.TERMINATED, closer.getState());
            assertTerminated(box);
            assertSame(closer, sink.reconciler);
            assertSame(closer, sink.closer);
            assertEquals(
                    failingReconcile
                            ? List.of("sync0", "sync0", "sync0", "close")
                            : List.of("sync0", "close"),
                    sink.steps.subList(2, sink.steps.size()));
            assertEquals(failingReconcile ? 6 : 0, coordinator.stats.sinkFailures.get());
            assertEquals(9, coordinator.stats.metricsInternalErrors.get());
        } finally {
            release.countDown();
            stop.complete(null);
            coordinator.onResourcesClosed();
            var cleanup =
                    PaimonStopResources.class.getDeclaredMethod(
                            "release", PaimonStopController.class);
            cleanup.setAccessible(true);
            cleanup.invoke(null, stop);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"normal", "childValue", "nullThread"})
    void retainedFreezeReleasesLaunchersAndLateResourceCloseUsesReservedThread(String mode)
            throws Exception {
        var sink = new RecordingSink();
        var stop = new PaimonStopController("abcdefgh", 20, 1, 30);
        var coordinator =
                new PaimonMetricsCoordinator(
                        config,
                        "012345abcdef",
                        stop,
                        new PaimonMicroBatchCoordinator(10, 1),
                        mock(Log.class),
                        System::nanoTime,
                        List.of(sink));
        stop.onTerminal(coordinator::onTerminalFreezeRequested);
        coordinator.start();
        try {
            Thread control = field(coordinator, "controlThread");
            PaimonMetricsDispatcher dispatcher = field(coordinator, "dispatcher");
            Object engine = field(dispatcher, "engine");
            Object task = field(dispatcher, "task");
            List<?> boxes = field(dispatcher, "mailboxes");
            Object box = boxes.get(0);
            Thread closer = field(box, "closeThread");
            Thread original = launcher(box).submit(Thread::currentThread).get(2, TimeUnit.SECONDS);
            assertEquals(Thread.State.NEW, closer.getState());
            assertTrue(closer.isDaemon());
            assertNull(closer.getContextClassLoader());
            assertNull(closer.getThreadGroup().getParent().getParent());
            for (Object channel : List.of(engine, task, box)) {
                assertFalse(launcher(channel).allowsCoreThreadTimeOut());
                assertEquals(1, launcher(channel).getPoolSize());
            }
            stop.start();
            stop.retain(stop.timeoutFailure(), this);
            control.join(3000);
            assertFalse(control.isAlive());
            PaimonMetricEvent summary = field(coordinator, "terminalSummary");
            assertEquals("FAILED_RETAINED", summary.fields.get("outcome"));
            assertTerminated(engine);
            assertTerminated(task);
            var launcher = launcher(box);
            ThreadPoolExecutor pool = field(box, "executor");
            assertTrue(launcher.allowsCoreThreadTimeOut());
            assertEquals(200, launcher.getKeepAliveTime(TimeUnit.MILLISECONDS));
            assertEquals(60_000, pool.getKeepAliveTime(TimeUnit.MILLISECONDS));
            // Only the healthy worker still has the production idle interval.
            pool.setKeepAliveTime(80, TimeUnit.MILLISECONDS);
            original.join(3000);
            assertFalse(original.isAlive());
            await(() -> launcher.getPoolSize() == 0 && pool.getPoolSize() == 0);
            assertFalse(launcher.isShutdown());
            assertEquals(Thread.State.NEW, closer.getState());
            assertEquals(List.of("DIAGNOSTIC_FAILURE", "SERVICE_STOP_SUMMARY"), sink.steps);
            var factory = launcher.getThreadFactory();
            var starts = new AtomicInteger();
            var inherited = new AtomicBoolean();
            var poison =
                    new InheritableThreadLocal<Boolean>() {
                        @Override
                        protected Boolean childValue(Boolean parent) {
                            inherited.set(true);
                            throw new SecurityException("cannot inherit caller state");
                        }
                    };
            launcher.setThreadFactory(
                    work -> {
                        if (starts.incrementAndGet() == 1 && mode.equals("nullThread")) return null;
                        return factory.newThread(work);
                    });
            if (mode.equals("childValue")) poison.set(true);
            try {
                coordinator.onResourcesClosed();
            } finally {
                poison.remove();
            }
            assertTerminated(box);
            closer.join(2000);
            assertEquals(Thread.State.TERMINATED, closer.getState());
            assertSame(closer, sink.reconciler);
            assertSame(closer, sink.closer);
            assertNull(field(box, "closeThread"));
            assertFalse(inherited.get());
            assertEquals(0, starts.get());
            var snapshot = coordinator.registry.snapshotActiveMetrics();
            assertTrue(snapshot.live.isEmpty());
            assertEquals(snapshot.snapshotVersion, (long) field(box, "lastReconciledVersion"));
            assertEquals(
                    List.of("DIAGNOSTIC_FAILURE", "SERVICE_STOP_SUMMARY", "sync0", "close"),
                    sink.steps);
            assertEquals(0, coordinator.stats.metricsInternalErrors.get());
        } finally {
            stop.complete(null);
            coordinator.onResourcesClosed();
            var cleanup =
                    PaimonStopResources.class.getDeclaredMethod(
                            "release", PaimonStopController.class);
            cleanup.setAccessible(true);
            cleanup.invoke(null, stop);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void freezeReleasesLauncherEvenWhenLogDeliveryBlocks(boolean alreadyDraining) throws Exception {
        start(null, event -> block());
        Object engine = field(output, "engine");
        ThreadPoolExecutor worker = field(engine, "executor");
        var launcher = launcher(engine);
        var allowLaunch = new CountDownLatch(1);
        try {
            if (!alreadyDraining) {
                launcher.submit(() -> allowLaunch.await(5, TimeUnit.SECONDS));
            }
            output.publish(regular);
            if (alreadyDraining) assertTrue(entered.await(2, TimeUnit.SECONDS));
            output.onTerminalFrozen();
            allowLaunch.countDown();
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertTrue(launcher.awaitTermination(2, TimeUnit.SECONDS));
            assertFalse(worker.isTerminated());
        } finally {
            allowLaunch.countDown();
            release.countDown();
        }
        assertTerminated(engine);
        assertEquals(0, stats.metricsInternalErrors.get());
    }

    private void assertDirectClose(Object box, RecordingSink sink, String... expected)
            throws Exception {
        assertTerminated(box);
        assertTerminated(field(output, "engine"));
        assertTerminated(field(output, "task"));
        await(() -> sink.steps.contains("close"));
        sink.closer.join(2000);
        assertFalse(sink.closer.isAlive());
        assertSame(sink.reconciler, sink.closer);
        assertEquals(List.of(expected), sink.steps);
        assertEquals(0, stats.metricsInternalErrors.get());
    }

    @Test
    void lateCloseDuringLauncherIdleExitCannotStrandFinalDrain() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        var original = launcher(box);
        var exiting = new AtomicReference<Thread>();
        // ScheduledThreadPoolExecutor fixes its queue internally. Delegate to a real pool
        // with the same getTask/worker-exit path and an observable empty-queue check.
        var pool =
                new ThreadPoolExecutor(
                        1,
                        1,
                        80,
                        TimeUnit.MILLISECONDS,
                        pauseIdleExit(exiting),
                        original.getThreadFactory());
        var launcher = mock(ScheduledThreadPoolExecutor.class, delegatesTo(pool));
        var inherited = new AtomicInteger();
        var poison =
                new InheritableThreadLocal<Boolean>() {
                    @Override
                    protected Boolean childValue(Boolean parent) {
                        inherited.incrementAndGet();
                        throw new SecurityException("cannot create a replacement launcher");
                    }
                };
        try {
            PaimonMetricsRegistryTest.set(box, "launcher", launcher);
            original.shutdown();
            assertTrue(original.awaitTermination(2, TimeUnit.SECONDS));
            // processWorkerExit constructs replacements on the retiring thread itself.
            pool.submit(() -> poison.set(true)).get(2, TimeUnit.SECONDS);
            output.onTerminalFrozen();
            await(entered);
            assertEquals(1, launcher.getPoolSize());
            poison.set(true);
            try {
                output.close();
            } finally {
                poison.remove();
                release.countDown();
            }
            exiting.get().join(2000);
            assertFalse(exiting.get().isAlive());
            assertEquals(0, inherited.get());
            assertTrue(pool.getQueue().isEmpty());
            assertDirectClose(box, sink, "sync0", "close");
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void lateCloseNeverCreatesLauncherOrWorkerFromTwoHopCaller() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        var launcher = launcher(box);
        ThreadPoolExecutor pool = field(box, "executor");
        var copies = new AtomicInteger();
        var poison =
                new InheritableThreadLocal<Integer>() {
                    @Override
                    protected Integer childValue(Integer hop) {
                        copies.incrementAndGet();
                        if (hop == 1) throw new SecurityException("launcher cannot create worker");
                        return hop + 1;
                    }
                };
        try {
            output.onTerminalFrozen();
            await(() -> launcher.getPoolSize() == 0 && pool.getPoolSize() == 0);
            poison.set(0);
            try {
                output.close();
            } finally {
                poison.remove();
            }
            await(() -> copies.get() >= 2 || sink.steps.contains("close"));
            assertEquals(0, copies.get());
            assertEquals(0, launcher.getTaskCount());
            assertEquals(0, pool.getLargestPoolSize());
            assertDirectClose(box, sink, "sync0", "close");
        } finally {
            launcher.shutdownNow();
            pool.shutdownNow();
        }
    }

    @Test
    void postFreezeCloseDoesNotWaitForAnIdleWorkerToTimeOut() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        ThreadPoolExecutor pool = field(box, "executor");
        pool.setKeepAliveTime(60, TimeUnit.SECONDS);
        output.publish(regular);
        await(() -> pool.getCompletedTaskCount() == 1);
        assertEquals(1, pool.getPoolSize());
        output.onTerminalFrozen();
        output.close();
        try {
            assertDirectClose(box, sink, "WRITE_HEARTBEAT", "sync0", "close");
        } finally {
            pool.shutdown();
        }
    }

    private BlockingQueue<Runnable> pauseIdleExit(AtomicReference<Thread> exiting) {
        return new ArrayBlockingQueue<Runnable>(1) {
            @Override
            public boolean isEmpty() {
                // Pause getTask after it observed an empty queue, before decrementing ctl.
                boolean empty = super.isEmpty();
                if (empty && exiting.compareAndSet(null, Thread.currentThread())) {
                    entered.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        // shutdown() may wake an idle launcher while it is exiting.
                        Thread.currentThread().interrupt();
                    }
                }
                return empty;
            }
        };
    }

    private ThreadPoolExecutor pauseWorkerExit(Object box, AtomicReference<Thread> exiting)
            throws Exception {
        ThreadPoolExecutor original = field(box, "executor");
        var pool =
                new ThreadPoolExecutor(
                        0,
                        1,
                        10,
                        TimeUnit.MILLISECONDS,
                        pauseIdleExit(exiting),
                        original.getThreadFactory());
        PaimonMetricsRegistryTest.set(box, "executor", pool);
        original.shutdown();
        output.publish(regular);
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        return pool;
    }

    @Test
    void replacementRegisteringBetweenConfirmationReadsKeepsOriginalDrain() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        var launcher = launcher(box);
        ThreadPoolExecutor original = field(box, "executor");
        var factory = original.getThreadFactory();
        var exiting = new AtomicReference<Thread>();
        var replacing = new CountDownLatch(1);
        var register = new CountDownLatch(1);
        var dequeue = new CountDownLatch(1);
        var replacementObserved = new CountDownLatch(1);
        var removals = new AtomicInteger();
        var finishExit =
                new FutureTask<>(
                        () -> {
                            register.countDown();
                            exiting.get().join(2000);
                            assertFalse(exiting.get().isAlive());
                            return null;
                        });
        var pool =
                new ThreadPoolExecutor(
                        0, 1, 10, TimeUnit.MILLISECONDS, pauseIdleExit(exiting), factory) {
                    @Override
                    public int getPoolSize() {
                        int size = super.getPoolSize();
                        // A pool-first read returns a stale zero after W2 registers and W1 exits.
                        if (size == 0 && replacing.getCount() == 0) finishExit.run();
                        if (size == 1 && finishExit.isDone()) replacementObserved.countDown();
                        return size;
                    }

                    @Override
                    public boolean remove(Runnable task) {
                        removals.incrementAndGet();
                        return super.remove(task);
                    }
                };
        Runnable drain;
        try {
            PaimonMetricsRegistryTest.set(box, "executor", pool);
            original.shutdown();
            output.publish(regular);
            await(entered);
            pool.setThreadFactory(
                    work -> {
                        replacing.countDown();
                        await(register);
                        return factory.newThread(
                                () -> {
                                    await(dequeue);
                                    work.run();
                                });
                    });
            output.close();
            await(() -> !pool.getQueue().isEmpty());
            drain = pool.getQueue().element();
            release.countDown();
            await(replacing);
            // A live W1 short-circuits the size read. Let a full confirmation pass,
            // then complete the same handoff if the stale-read hook never fired.
            long before = launcher.getCompletedTaskCount();
            await(() -> launcher.getCompletedTaskCount() >= before + 2);
            finishExit.run();
            finishExit.get(2, TimeUnit.SECONDS);
            // Let confirm observe W2 in the pool while it still cannot take the drain.
            await(replacementObserved);
            assertEquals(1, pool.getPoolSize());
            assertEquals(0, removals.get());
            assertSame(drain, pool.getQueue().element());
        } finally {
            release.countDown();
            register.countDown();
            dequeue.countDown();
        }
        assertTerminated(box);
        assertTrue((boolean) field(drain, "entered"));
        assertEquals(2, pool.getCompletedTaskCount());
        assertEquals(List.of("WRITE_HEARTBEAT", "sync0", "close"), sink.steps);
        assertEquals(0, stats.metricsInternalErrors.get());
    }

    @Test
    void slowHealthyReplacementKeepsOriginalDrainAcrossConfirmations() throws Exception {
        var sink = new RecordingSink();
        output =
                new PaimonMetricsDispatcher(
                        config,
                        stats,
                        null,
                        registry::snapshotActiveMetrics,
                        List.of(sink),
                        NoopMetricsSink.INSTANCE,
                        80,
                        100);
        registry.bind(output);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        var launcher = launcher(box);
        var exiting = new AtomicReference<Thread>();
        var pool = pauseWorkerExit(box, exiting);
        var factory = pool.getThreadFactory();
        var replacing = new CountDownLatch(1);
        var proceed = new CountDownLatch(1);
        pool.setThreadFactory(
                work -> {
                    if (Thread.currentThread() == exiting.get()) {
                        replacing.countDown();
                        await(proceed);
                    }
                    return factory.newThread(work);
                });
        Runnable drain;
        try {
            output.close();
            await(() -> !pool.getQueue().isEmpty());
            drain = pool.getQueue().element();
            release.countDown();
            await(replacing);
            assertEquals(0, pool.getPoolSize());
            assertTrue(exiting.get().isAlive());
            // Only confirmations remain. Allow for one already in flight, then five full intervals.
            long before = launcher.getCompletedTaskCount();
            await(() -> launcher.getCompletedTaskCount() >= before + 6);
            assertEquals(0, stats.metricsInternalErrors.get());
            assertSame(drain, pool.getQueue().element());
        } finally {
            release.countDown();
            proceed.countDown();
        }
        assertTerminated(box);
        assertTrue((boolean) field(drain, "entered"));
        assertEquals(2, pool.getCompletedTaskCount());
        assertEquals(List.of("WRITE_HEARTBEAT", "sync0", "close"), sink.steps);
        assertEquals(0, stats.metricsInternalErrors.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"factory", "nullThread", "startFailure", "childValue"})
    void failedReplacementDuringIdleExitCannotStrandClose(String mode) throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        ScheduledThreadPoolExecutor launcher = launcher(box);
        var exiting = new AtomicReference<Thread>();
        var pool = pauseWorkerExit(box, exiting);
        var queue = pool.getQueue();
        var factory = pool.getThreadFactory();
        Thread old = exiting.get();
        var failure = new SecurityException(mode);
        var replacements = new AtomicInteger();
        var uncaught = new AtomicReference<Throwable>();
        var inherited =
                new InheritableThreadLocal<Boolean>() {
                    @Override
                    protected Boolean childValue(Boolean parent) {
                        throw failure;
                    }
                };
        old.setUncaughtExceptionHandler((thread, error) -> uncaught.set(error));
        pool.setThreadFactory(
                work -> {
                    // Only processWorkerExit on the retiring worker may fail.
                    if (Thread.currentThread() != old) return factory.newThread(work);
                    replacements.incrementAndGet();
                    switch (mode) {
                        case "nullThread":
                            return null;
                        case "startFailure":
                            return new Thread(work) {
                                @Override
                                public synchronized void start() {
                                    throw failure;
                                }
                            };
                        case "childValue":
                            inherited.set(true);
                            return factory.newThread(work);
                        default:
                            throw failure;
                    }
                });

        // Enqueue both tasks on the launcher so confirmation cannot race the exit barrier.
        Callable<Void> verifyOrphan =
                () -> {
                    assertEquals(1, pool.getPoolSize());
                    assertEquals(1, queue.size());
                    release.countDown();
                    old.join(2000);
                    assertFalse(old.isAlive());
                    assertEquals(0, pool.getPoolSize());
                    assertEquals(1, queue.size());
                    return null;
                };
        var barrier =
                launcher.submit(
                        () -> {
                            output.close();
                            return launcher.submit(verifyOrphan);
                        });
        barrier.get(2, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);
        assertEquals(1, replacements.get());
        assertSame(mode.equals("nullThread") ? null : failure, uncaught.get());
        assertTrue(launcher.awaitTermination(3, TimeUnit.SECONDS));
        assertTrue(pool.awaitTermination(2, TimeUnit.SECONDS));
        assertTrue(queue.isEmpty());
        assertEquals(List.of("WRITE_HEARTBEAT", "sync0", "close"), sink.steps);
        assertEquals(1, stats.metricsInternalErrors.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void blockedWorkerCreationCannotDelayOtherChannels(boolean blockEngine) throws Exception {
        var engine = new RecordingSink();
        var sink = new RecordingSink();
        var peer = new RecordingSink();
        start(null, engine, sink, peer);
        List<?> boxes = field(output, "mailboxes");
        Object engineChannel = field(output, "engine");
        Object blocked = blockEngine ? engineChannel : boxes.get(0);
        Object healthy = blockEngine ? boxes.get(0) : engineChannel;
        ThreadPoolExecutor pool = field(blocked, "executor");
        ThreadFactory factory = pool.getThreadFactory();
        var starter = new AtomicReference<Thread>();
        pool.setThreadFactory(
                work -> {
                    starter.set(Thread.currentThread());
                    block();
                    return factory.newThread(work);
                });

        var engineSteps = List.of("WRITE_HEARTBEAT", "SERVICE_STOP_SUMMARY", "close");
        var sinkSteps = List.of("WRITE_HEARTBEAT", "SERVICE_STOP_SUMMARY", "sync0", "close");
        try {
            output.publish(regular);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertTrue(starter.get().isDaemon());
            assertNull(starter.get().getContextClassLoader());
            assertNull(starter.get().getThreadGroup().getParent().getParent());
            output.publish(event(EventType.SERVICE_STOP_SUMMARY, "INFO", Map.of()));
            registry.close();
            output.close();

            assertTerminated(healthy);
            assertTerminated(boxes.get(1));
            assertTerminated(field(output, "task"));
            assertEquals(sinkSteps, peer.steps);
            assertEquals(blockEngine ? List.of() : engineSteps, engine.steps);
            assertEquals(blockEngine ? sinkSteps : List.of(), sink.steps);
            assertFalse(launcher(blocked).isShutdown());
        } finally {
            release.countDown();
        }
        assertTerminated(blocked);
        assertEquals(engineSteps, engine.steps);
        assertEquals(sinkSteps, sink.steps);
        assertEquals(0, stats.metricsInternalErrors.get());
    }

    @Test
    void last33SlotsRaceAndPriorityEvictsOldestWarn() throws Exception {
        List<String> lines = new CopyOnWriteArrayList<>();
        Log log =
                mock(
                        Log.class,
                        call -> {
                            lines.add(call.getArgument(0));
                            if (lines.size() == 1) block();
                            return null;
                        });
        start(log, NoopMetricsSink.INSTANCE);
        output.publish(regular);
        output.publish(event(EventType.DIAGNOSTIC_FAILURE, "ERROR", Map.of()));
        output.publish(event(EventType.DEGRADATION_ALERT, "WARN", Map.of("id", -1)));
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        for (int i = 0; i < 223; i++)
            output.publish(event(EventType.DEGRADATION_ALERT, "WARN", Map.of("id", i)));
        var pool = Executors.newFixedThreadPool(16);
        CountDownLatch go = new CountDownLatch(1);
        try {
            for (int i = 0; i < 64; i++)
                pool.submit(
                        () -> {
                            go.await();
                            output.publish(
                                    event(EventType.DEGRADATION_ALERT, "WARN", Map.of("id", 999)));
                            return null;
                        });
            go.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(3, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        assertEquals(63, stats.droppedTaskLogs.get());
        for (int i = 0; i < 32; i++)
            output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", i)));
        output.publish(event(EventType.SERVICE_STOP_SUMMARY, "INFO", Map.of()));
        assertEquals(64, stats.droppedTaskLogs.get());
        release.countDown();
        await(() -> lines.size() == 257);
        assertTrue(lines.get(1).endsWith("id=1"));
        assertTrue(lines.get(256).contains("service_stop_summary"));
    }

    static void register(PaimonMetricsRegistry.TableMetricScope table) {
        table.export(
                "connectorWrite",
                "microbatch_buffered_records",
                Map.of(),
                PaimonMetricsRegistry.gauge(() -> 1));
    }

    @Test
    void overflowPurgesQueuedRegisterAndRetriesSnapshotWithoutTraffic() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger registrations = new AtomicInteger();
        AtomicLong version = new AtomicLong();
        start(
                null,
                NoopMetricsSink.INSTANCE,
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent e) {
                        block();
                    }

                    public void onMetricRegistered(
                            MetricScopeId id, PaimonMetricDescriptor d, ReadOnlyMetric h) {
                        registrations.incrementAndGet();
                    }

                    public void onReconcile(long v, List<RegisteredMetricEntry> live) {
                        if (calls.incrementAndGet() == 1) throw new AssertionError();
                        if (live.isEmpty()) version.set(v);
                    }
                });
        output.publish(regular);
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        var table = registry.openTable("db.t");
        register(table);
        for (int i = 0; i < 1023; i++) output.publish(regular);
        table.close();
        assertEquals(1, stats.lifecycleDispatchOverflows.get());
        release.countDown();
        await(() -> version.get() == 2);
        assertEquals(0, registrations.get());
        assertEquals(1, stats.sinkFailures.get());
    }

    @Test
    void idleRegisterAndCloseFailuresReconcileAndFinalBarrierPrecedesClose() throws Exception {
        List<String> steps = new CopyOnWriteArrayList<>();
        start(
                null,
                NoopMetricsSink.INSTANCE,
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent event) {}

                    public void onMetricRegistered(
                            MetricScopeId id, PaimonMetricDescriptor d, ReadOnlyMetric m) {
                        steps.add("register");
                        throw new AssertionError();
                    }

                    public void onMetricGroupClosed(MetricScopeId id, String group) {
                        steps.add("remove");
                        throw new IllegalStateException();
                    }

                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        steps.add(version + "/" + live.size());
                    }

                    public void close() {
                        steps.add("close");
                    }
                });
        var table = registry.openTable("db.t");
        register(table);
        await(() -> steps.contains("1/1"));
        table.close();
        await(() -> steps.contains("2/0"));
        assertEquals(2, stats.sinkFailures.get());
        registry.close();
        output.close();
        await(() -> steps.contains("close"));
        assertEquals(List.of("register", "1/1", "remove", "2/0", "2/0", "close"), steps);
    }

    @Test
    void normalCloseDrainsFifoThenRetriesFinalBarrierBeforeClosing() throws Exception {
        List<String> steps = new CopyOnWriteArrayList<>();
        AtomicInteger attempts = new AtomicInteger();
        start(
                null,
                NoopMetricsSink.INSTANCE,
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent e) {
                        if (steps.isEmpty()) block();
                        steps.add("event");
                    }

                    public void onMetricRegistered(
                            MetricScopeId id, PaimonMetricDescriptor d, ReadOnlyMetric h) {
                        steps.add("register");
                    }

                    public void onMetricGroupClosed(MetricScopeId id, String group) {
                        steps.add("remove");
                    }

                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        steps.add("sync" + live.size());
                        if (attempts.incrementAndGet() == 1) throw new AssertionError();
                    }

                    public void close() {
                        steps.add("close");
                    }
                });
        output.publish(regular);
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        register(registry.openTable("db.t"));
        output.publish(regular);
        registry.close();
        output.close();
        assertTrue(steps.isEmpty());
        release.countDown();
        await(() -> steps.contains("close"));
        assertEquals(
                List.of("event", "register", "event", "remove", "sync0", "sync0", "close"), steps);
        assertEquals(1, stats.sinkFailures.get());
    }

    @Test
    void permanentFinalReconcileFailureStillClosesAndReleasesSink() throws Exception {
        var steps = new CopyOnWriteArrayList<String>();
        var failing = new AtomicBoolean(true);
        start(
                null,
                NoopMetricsSink.INSTANCE,
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent e) {}

                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        steps.add("sync" + live.size());
                        if (failing.get()) throw new AssertionError("reconcile failed");
                    }

                    public void close() {
                        steps.add("close");
                        throw new IllegalStateException("close failed");
                    }
                });
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        try {
            registry.close();
            output.close();
            assertTerminated(box);
            assertEquals(List.of("sync0", "sync0", "sync0", "close"), steps);
            assertEquals(4, stats.sinkFailures.get());
            assertNull(field(box, "sink"));
            assertNull(field(box, "snapshots"));
        } finally {
            failing.set(false); // Allow cleanup even if a regression retries forever.
        }
    }

    @Test
    void closeDuringThirdFrozenReconcileStillRunsFinalBarrier() throws Exception {
        var attempts = new AtomicInteger();
        var closedAfter = new AtomicInteger();
        start(
                null,
                NoopMetricsSink.INSTANCE,
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent event) {}

                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        if (attempts.incrementAndGet() == 3) block();
                        throw new IllegalStateException("reconcile failed");
                    }

                    public void close() {
                        closedAfter.set(attempts.get());
                    }
                });
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        Thread closer = field(box, "closeThread");
        var allowLaunch = new CountDownLatch(1);
        launcher(box).execute(() -> await(allowLaunch));
        try {
            output.lifecycle(2, ignored -> {}); // A version gap requires a snapshot.
            output.onTerminalFrozen();
            allowLaunch.countDown();
            await(entered);
            output.close();
            // The closer yields to the active drain before its third failure returns.
            closer.join(2000);
            assertEquals(Thread.State.TERMINATED, closer.getState());
        } finally {
            allowLaunch.countDown();
            release.countDown();
        }
        assertTerminated(box);
        assertEquals(6, closedAfter.get());
        assertNull(field(box, "activeDrain"));
    }

    @Test
    void finalCloseWakesIdleBackoffImmediately() throws Exception {
        AtomicInteger callbacks = new AtomicInteger();
        CountDownLatch closed = new CountDownLatch(1);
        PaimonMetricsSink sink =
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent e) {}

                    public void onMetricRegistered(
                            MetricScopeId id, PaimonMetricDescriptor d, ReadOnlyMetric m) {
                        throw new AssertionError();
                    }

                    public void onReconcile(long version, List<RegisteredMetricEntry> live) {
                        if (live.isEmpty()) callbacks.incrementAndGet();
                    }

                    public void close() {
                        closed.countDown();
                    }
                };
        output =
                new PaimonMetricsDispatcher(
                        config,
                        stats,
                        null,
                        registry::snapshotActiveMetrics,
                        List.of(sink),
                        NoopMetricsSink.INSTANCE,
                        100,
                        5000);
        registry.bind(output);
        register(registry.openTable("db.t"));
        await(() -> stats.sinkFailures.get() == 1);
        registry.close();
        output.close();
        assertTrue(closed.await(1, TimeUnit.SECONDS));
        assertEquals(1, callbacks.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void lateCloseRacingInFlightLaunchStillTerminatesExecutorWithEmptyQueue(boolean pauseInOffer)
            throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        Thread closer = field(box, "closeThread");
        ThreadPoolExecutor original = field(box, "executor");
        var reached = new CountDownLatch(1);
        var proceed = new CountDownLatch(1);
        var queue =
                new ArrayBlockingQueue<Runnable>(1) {
                    @Override
                    public boolean offer(Runnable r) {
                        if (pauseInOffer) {
                            reached.countDown();
                            await(proceed);
                        }
                        return super.offer(r);
                    }
                };
        var pool =
                new ThreadPoolExecutor(
                        0,
                        1,
                        80,
                        TimeUnit.MILLISECONDS,
                        queue,
                        work -> {
                            throw new SecurityException("two-hop worker rejected");
                        }) {
                    @Override
                    public void execute(Runnable command) {
                        if (!pauseInOffer) {
                            reached.countDown();
                            await(proceed);
                        }
                        super.execute(command);
                    }

                    @Override
                    public boolean remove(Runnable task) {
                        boolean removed = super.remove(task);
                        proceed.countDown();
                        return removed;
                    }
                };
        PaimonMetricsRegistryTest.set(box, "executor", pool);
        original.shutdown();

        try {
            output.publish(event(EventType.SERVICE_STOP_SUMMARY, "INFO", Map.of()));
            assertTrue(reached.await(2, TimeUnit.SECONDS));
            output.onTerminalFrozen();
            registry.close();
            output.close();
            assertTrue(proceed.await(2, TimeUnit.SECONDS));
        } finally {
            proceed.countDown();
        }
        closer.join(2000);
        assertEquals(Thread.State.TERMINATED, closer.getState());
        assertTerminated(box);
        assertTrue(queue.isEmpty());
        assertEquals(List.of("SERVICE_STOP_SUMMARY", "sync0", "close"), sink.steps);
    }

    @Test
    void nullTaskLogSkipsTaskLauncherPrestartWhilePrestartingActiveChannels() throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        Object engine = field(output, "engine");
        Object task = field(output, "task");
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);

        assertTrue(launcher(task).allowsCoreThreadTimeOut());
        assertEquals(0, launcher(task).getPoolSize());
        assertFalse(launcher(engine).allowsCoreThreadTimeOut());
        assertEquals(1, launcher(engine).getPoolSize());
        assertFalse(launcher(box).allowsCoreThreadTimeOut());
        assertEquals(1, launcher(box).getPoolSize());

        registry.close();
        output.close();
        assertTerminated(engine);
        assertTerminated(task);
        assertTerminated(box);
        assertEquals(0, launcher(task).getLargestPoolSize());
        assertEquals(0, ((ThreadPoolExecutor) field(task, "executor")).getLargestPoolSize());
    }

    @Test
    void priorityFullQueueFastRejectsAndTracksLowPriorityCountAcrossDrainAndEviction()
            throws Exception {
        List<String> lines = new CopyOnWriteArrayList<>();
        CountDownLatch entered2 = new CountDownLatch(1);
        CountDownLatch release2 = new CountDownLatch(1);
        AtomicInteger blockOnCount = new AtomicInteger(1);
        Log log =
                mock(
                        Log.class,
                        call -> {
                            lines.add(call.getArgument(0));
                            int count = lines.size();
                            if (count == 1) {
                                block();
                            } else if (count == blockOnCount.get()) {
                                entered2.countDown();
                                try {
                                    release2.await(15, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    throw new AssertionError(e);
                                }
                            }
                            return null;
                        });
        start(log, NoopMetricsSink.INSTANCE);
        Object task = field(output, "task");
        Deque<?> queue = field(task, "queue");

        // Phase 1: Fill task queue with 256 priority events -> lowPriorityCount == 0 fast reject.
        output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", -1)));
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        for (int i = 0; i < 256; i++) {
            output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", i)));
        }
        assertEquals(256, queue.size());
        assertEquals(0, (int) field(task, "lowPriorityCount"));
        assertEquals(0, stats.droppedTaskLogs.get());

        for (int i = 0; i < 10; i++) {
            output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", 1000 + i)));
        }
        output.publish(event(EventType.SERVICE_STOP_SUMMARY, "INFO", Map.of()));
        assertEquals(11, stats.droppedTaskLogs.get());
        assertEquals(256, queue.size());
        assertEquals(0, (int) field(task, "lowPriorityCount"));

        release.countDown();
        await(() -> lines.size() == 257);
        assertEquals(0, (int) field(task, "lowPriorityCount"));
        assertTrue(queue.isEmpty());

        // Phase 2: Mix WARN + ERROR, verify eviction decrements lowPriorityCount accurately.
        blockOnCount.set(258);
        try {
            output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", 2000)));
            assertTrue(entered2.await(2, TimeUnit.SECONDS));
            for (int i = 0; i < 224; i++) {
                output.publish(event(EventType.DEGRADATION_ALERT, "WARN", Map.of("id", i)));
            }
            assertEquals(224, (int) field(task, "lowPriorityCount"));
            for (int i = 0; i < 32; i++) {
                output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", 3000 + i)));
            }
            assertEquals(256, queue.size());
            assertEquals(224, (int) field(task, "lowPriorityCount"));
            // 5 more priority events must evict 5 oldest WARN events.
            for (int i = 0; i < 5; i++) {
                output.publish(event(EventType.DEGRADATION_ALERT, "ERROR", Map.of("id", 4000 + i)));
            }
            assertEquals(256, queue.size());
            assertEquals(219, (int) field(task, "lowPriorityCount"));
            assertEquals(16, stats.droppedTaskLogs.get());
        } finally {
            release2.countDown();
        }
        await(() -> lines.size() == 257 + 257);
        assertEquals(0, (int) field(task, "lowPriorityCount"));
        assertTrue(queue.isEmpty());
        // First queued WARN after the blocker (id=0..4 evicted) must be id=5.
        assertTrue(lines.get(258).endsWith("id=5"));
    }
}
