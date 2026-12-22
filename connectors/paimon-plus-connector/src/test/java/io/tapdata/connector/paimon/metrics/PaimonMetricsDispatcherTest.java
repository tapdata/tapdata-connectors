package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.LogMetricsSinkTest.event;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.field;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.entity.logger.Log;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

    static final class RecordingSink implements PaimonMetricsSink {
        final List<String> steps = new CopyOnWriteArrayList<>();

        public void onEvent(PaimonMetricEvent event) {
            steps.add(event.type.name());
        }

        public void onReconcile(long version, List<RegisteredMetricEntry> live) {
            steps.add("sync" + live.size());
        }

        public void close() {
            steps.add("close");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"factory", "nullThread", "startFailure", "childValue"})
    void failedReplacementDuringIdleExitCannotStrandClose(String mode) throws Exception {
        var sink = new RecordingSink();
        start(null, NoopMetricsSink.INSTANCE, sink);
        List<?> boxes = field(output, "mailboxes");
        Object box = boxes.get(0);
        ScheduledThreadPoolExecutor launcher = launcher(box);
        ThreadPoolExecutor original = field(box, "executor");
        ThreadFactory factory = original.getThreadFactory();
        var exiting = new AtomicReference<Thread>();
        var queue =
                new ArrayBlockingQueue<Runnable>(1) {
                    @Override
                    public boolean isEmpty() {
                        // Pause getTask after it observed an empty queue, before decrementing ctl.
                        boolean empty = super.isEmpty();
                        if (empty && exiting.compareAndSet(null, Thread.currentThread())) block();
                        return empty;
                    }
                };
        var pool = new ThreadPoolExecutor(0, 1, 10, TimeUnit.MILLISECONDS, queue, factory);
        PaimonMetricsRegistryTest.set(box, "executor", pool);
        original.shutdown();
        output.publish(regular);
        assertTrue(entered.await(2, TimeUnit.SECONDS));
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
}
