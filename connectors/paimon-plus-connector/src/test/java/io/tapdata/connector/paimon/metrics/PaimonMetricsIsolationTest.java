package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static java.util.concurrent.TimeUnit.SECONDS;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.metrics.CommitMetricsPolicyTest.Fixture;
import io.tapdata.connector.paimon.service.*;
import io.tapdata.connector.paimon.write.*;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLogger;

import org.apache.log4j.*;
import org.apache.log4j.spi.LoggingEvent;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.operation.AbstractFileStoreWrite;
import org.apache.paimon.operation.metrics.CompactTimer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

class PaimonMetricsIsolationTest {
    @TempDir Path temp;

    /** Remains blocked across all business/STOP assertions, even on interrupt. */
    static class Block implements AutoCloseable {
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);

        void block() {
            entered.countDown();
            boolean interrupted = false;
            for (; ; ) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }

        public void close() {
            release.countDown();
        }
    }

    static class BlockingAppender extends AppenderSkeleton implements AutoCloseable {
        final Block block = new Block();
        final Logger logger;
        final Level previous;
        volatile Throwable failure;

        BlockingAppender(String name) {
            logger = Logger.getLogger(name);
            previous = logger.getLevel();
            logger.setLevel(Level.INFO);
            logger.addAppender(this);
        }

        protected void append(LoggingEvent event) {
            if (event.getThrowableInformation() != null)
                failure = event.getThrowableInformation().getThrowable();
            block.block();
        }

        public boolean requiresLayout() {
            return false;
        }

        public void close() {
            block.close();
            logger.removeAppender(this);
            logger.setLevel(previous);
        }
    }

    static class BlockingTapLogger implements AutoCloseable {
        final Block block = new Block();
        final TapLogger.LogListener previous;

        BlockingTapLogger() {
            previous = TapLogger.getLogListener();
            TapLogger.setLogListener(
                    new TapLogger.LogListener() {
                        @Override
                        public void debug(String log) {}

                        @Override
                        public void info(String log) {
                            maybeBlock(log);
                        }

                        @Override
                        public void warn(String log) {
                            maybeBlock(log);
                        }

                        @Override
                        public void error(String log) {
                            maybeBlock(log);
                        }

                        @Override
                        public void fatal(String log) {}

                        @Override
                        public void memory(String log) {}

                        private void maybeBlock(String log) {
                            if (log != null && log.contains("[paimon-metrics]")) {
                                block.block();
                            }
                        }
                    });
        }

        public void close() {
            block.close();
            TapLogger.setLogListener(previous);
        }
    }

    static void fault(boolean assertion) {
        if (assertion) throw new AssertionError("metrics");
        throw new IllegalStateException("metrics");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void m05HistogramReportObserverAndClosePreserveBusinessEvidence(boolean assertion)
            throws Exception {
        for (boolean enabled : List.of(false, true)) {
            try (Fixture f = new Fixture()) {
                if (!enabled) set(f.ctx, "metrics", null);
                var group = f.kernel.getMetricGroup();
                var histogram = group.histogram("commitDuration", 100);
                set(histogram, "report", (Runnable) () -> fault(assertion));
                var direct = new IllegalArgumentException("direct");
                var recovery = new IllegalStateException("recovery");
                doAnswer(
                                i -> {
                                    if (enabled) f.report(1, 1, false, false);
                                    throw direct;
                                })
                        .when(f.committer)
                        .commit(anyLong(), anyList());
                when(f.committer.filterAndCommit(anyMap()))
                        .thenAnswer(
                                i -> {
                                    if (enabled) f.report(1, 1, false, false);
                                    throw recovery;
                                });
                Thread.currentThread().interrupt();
                try {
                    assertSame(recovery, assertThrows(IllegalStateException.class, f.ctx::commit));
                    assertTrue(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
                assertTrue(f.ctx.hasPendingCommit());
                assertSame(direct, recovery.getSuppressed()[0]);
                verify(f.committer, times(1)).filterAndCommit(anyMap());
                verifyNoInteractions(f.store);
                if (enabled) {
                    assertEquals(2, f.c.stats.metricsInternalErrors.get());
                    Runnable original = field(group, "onClose");
                    set(
                            group,
                            "onClose",
                            (Runnable)
                                    () -> {
                                        original.run();
                                        fault(assertion);
                                    });
                }
                f.ctx.close();
                assertTrue(f.ctx.cleanupComplete());
                if (enabled) assertEquals(3, f.c.stats.metricsInternalErrors.get());
            }
        }
        var observer =
                new PaimonCompactionObserver() {
                    public Object onSubmitted(long id, long at) {
                        fault(assertion);
                        return null;
                    }

                    public void onStarted(long id, Object h, long at) {
                        fault(assertion);
                    }

                    public void onTerminal(
                            long id,
                            Object h,
                            CompactionOutcome o,
                            long end,
                            long ms,
                            int b,
                            int a,
                            long input,
                            long output,
                            String type,
                            String summary) {
                        fault(assertion);
                    }
                };
        var executor = new PaimonCompactionExecutor("isolation", observer);
        try {
            assertNotNull(
                    executor.submit(CompactionMetricsPolicyTest.task(CompactResult::new))
                            .get(3, SECONDS));
            assertDoesNotThrow(executor::audit);
            Error root = new AssertionError("control");
            var failed =
                    executor.submit(
                            CompactionMetricsPolicyTest.task(
                                    () -> {
                                        throw root;
                                    }));
            assertSame(root, assertThrows(ExecutionException.class, failed::get).getCause());
            assertSame(root, assertThrows(IllegalStateException.class, executor::audit).getCause());
        } finally {
            executor.shutdown();
            assertTrue(executor.awaitTermination(3, SECONDS));
        }
    }

    @Test
    void throwingTaskAndExternalSinksCannotBreakPublicationOrCleanup() throws Exception {
        var external =
                new PaimonMetricsSink() {
                    public void onEvent(PaimonMetricEvent e) {
                        throw new AssertionError();
                    }

                    public void close() {
                        throw new IllegalStateException();
                    }
                };
        Local f = new Local(temp, true, x -> {}, true, external);
        try {
            Log task = mock(Log.class);
            doThrow(new AssertionError()).when(task).info(anyString());
            set(field(f.metrics, "dispatcher"), "taskLog", task);
            var t = f.create("throwing", "2", false, true);
            f.insert(t, 1, false);
            f.service.afterInitialSync(f.context, t);
            await(() -> f.metrics.stats.sinkFailures.get() >= 3);
            assertFalse(f.writer(t).hasPendingCommit());
            f.insert(t, 2, true);
        } finally {
            f.close();
        }
        assertEquals("SUCCESS", f.first(EventType.SERVICE_STOP_SUMMARY).fields.get("outcome"));
        await(() -> f.metrics.registry.snapshotActiveMetrics().live.isEmpty());
    }

    @Test
    void m06AllThreeOutputWorkersBlockedWhileWritesAndStopComplete() throws Exception {
        try (var engine = new BlockingTapLogger();
                var tap = new Block();
                var external = new Block()) {
            Local f = new Local(temp, true, x -> {}, true, e -> external.block());
            // Block only the dispatcher's TapLog. Existing synchronous commit debug remains live.
            Log task = mock(Log.class);
            doAnswer(
                            i -> {
                                tap.block();
                                return null;
                            })
                    .when(task)
                    .info(anyString());
            set(field(f.metrics, "dispatcher"), "taskLog", task);
            try {
                var t = f.create("busy", "2", false, true);
                f.insert(t, 1, false);
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6), () -> f.service.afterInitialSync(f.context, t));
                for (var block : List.of(engine.block, tap, external))
                    assertTrue(block.entered.await(3, SECONDS));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6),
                        () -> {
                            f.insert(t, 2, true);
                            f.service.close();
                        });
                assertFalse(f.stop.terminal().retained);
                assertEquals(
                        2L, f.first(EventType.SERVICE_STOP_SUMMARY).fields.get("totalRecords"));
            } finally {
                engine.block.close();
                tap.close();
                external.close();
                f.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"register", "unregister", "close"})
    void m07LifecycleWorkersCannotBlockFactoryDdlOrStop(String phase) throws Exception {
        try (var block = new Block()) {
            var sink =
                    new PaimonMetricsSink() {
                        public void onEvent(PaimonMetricEvent event) {}

                        public void onMetricRegistered(
                                MetricScopeId id,
                                PaimonMetricDescriptor descriptor,
                                ReadOnlyMetric metric) {
                            if (phase.equals("register") && id.generationId() != 0) block.block();
                        }

                        public void onMetricGroupClosed(MetricScopeId id, String group) {
                            if (phase.equals("unregister")) block.block();
                        }

                        public void close() {
                            if (phase.equals("close")) block.block();
                        }
                    };
            Local f = new Local(temp, true, x -> {}, true, sink);
            try {
                var t = f.create("blocked", "2", false, true);
                assertTimeoutPreemptively(Duration.ofSeconds(6), () -> f.insert(t, 1, false));
                if (phase.equals("register")) assertTrue(block.entered.await(3, SECONDS));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6), () -> f.service.dropTable("blocked"));
                if (phase.equals("unregister")) assertTrue(block.entered.await(3, SECONDS));
                assertTimeoutPreemptively(Duration.ofSeconds(6), f.service::close);
                assertTrue(block.entered.await(3, SECONDS));
                assertEquals(
                        "SUCCESS", f.first(EventType.SERVICE_STOP_SUMMARY).fields.get("outcome"));
            } finally {
                block.close();
                f.close();
            }
        }
    }

    @Test
    void m10LateIoAlertSurvivesThrowingSink() throws Exception {
        try (Fixture f = new Fixture(true)) {
            PaimonMetricsDispatcher dispatcher = field(f.c, "dispatcher");
            Object channel = field(dispatcher, "engine");
            set(
                    channel,
                    "sink",
                    (PaimonMetricsSink)
                            e -> {
                                throw new AssertionError();
                            });
            CompactionMetricsPolicyTest.lateIo(f);
            assertEquals(
                    "COMPACTION_FAILED", f.first(EventType.DEGRADATION_ALERT).get("alertCode"));
            await(() -> f.c.stats.sinkFailures.get() > 0);
        }
    }

    @Test
    void m21ActualNativeClockRegressionBlocksWorkerButNotStopAndDisabledSkipsActivation()
            throws Exception {
        try (Local disabled = new Local(temp.resolve("off"), false, x -> {})) {
            var t = disabled.create("off", "2", false, true);
            disabled.insert(t, 1, true);
            AbstractFileStoreWrite<?> write =
                    field(field(disabled.writer(t), "nativeWriteAccess"), "write");
            assertNull(write.compactionMetrics());
        }
        Local f = new Local(temp.resolve("on"), true, x -> {}, true);
        var t = f.create("on_table", "2", false, true);
        f.insert(t, 1, true);
        AbstractFileStoreWrite<?> write = field(field(f.writer(t), "nativeWriteAccess"), "write");
        var reporter = write.compactionMetrics().createReporter(BinaryRow.EMPTY_ROW, 99);
        PaimonCompactionLifecycle lifecycle = field(f.writer(t), "compactionLifecycle");
        var executor = lifecycle.compactionExecutor();
        set(f.stop, "totalNanos", SECONDS.toNanos(1));
        try (var appender = new BlockingAppender(CompactTask.class.getName())) {
            executor.submit(
                    new CompactTask(reporter) {
                        @Override
                        protected CompactResult doCompact() throws Exception {
                            // Simulate NTP rollback inside this worker's real 1.3.2 timer.
                            CompactTimer timer = reporter.getCompactTimer();
                            set(timer, "lastCallMillis", System.currentTimeMillis() + 60000L);
                            return new CompactResult();
                        }
                    });
            assertTrue(appender.block.entered.await(4, SECONDS));
            assertInstanceOf(IllegalArgumentException.class, appender.failure);
            assertTrue(appender.failure.getMessage().contains("must not decrease"));
            long start = System.nanoTime();
            assertTimeoutPreemptively(
                    Duration.ofSeconds(4),
                    () ->
                            assertThrows(
                                    PaimonStopController.StopTimeoutException.class,
                                    f.service::close));
            assertTrue(System.nanoTime() - start >= SECONDS.toNanos(1));
            assertTrue(f.stop.terminal().retained && f.stop.terminal().timedOut);
            assertEquals(
                    "FAILED_RETAINED",
                    f.first(EventType.SERVICE_STOP_SUMMARY).fields.get("outcome"));
            assertFalse(executor.isTerminated());
        } finally {
            executor.shutdown();
            assertTrue(executor.awaitTermination(4, SECONDS));
            Thread worker = field(f.stop, "worker");
            if (worker != null) worker.join(3000);
            var recover = PaimonService.class.getDeclaredMethod("recoverRetainedResources");
            recover.setAccessible(true);
            recover.invoke(f.service);
        }
        await(() -> f.metrics.registry.snapshotActiveMetrics().live.isEmpty());
        assertEquals(1, f.events(EventType.SERVICE_STOP_SUMMARY).size());
    }

    @Test
    void initFailureLogsSanitizedTapLoggerWarnAndLeavesServiceUsable() throws Exception {
        List<String> warns = new CopyOnWriteArrayList<>();
        TapLogger.LogListener previous = TapLogger.getLogListener();
        TapLogger.setLogListener(
                new TapLogger.LogListener() {
                    @Override
                    public void debug(String log) {}

                    @Override
                    public void info(String log) {}

                    @Override
                    public void warn(String log) {
                        warns.add(log);
                    }

                    @Override
                    public void error(String log) {}

                    @Override
                    public void fatal(String log) {}

                    @Override
                    public void memory(String log) {}
                });
        PaimonService service = null;
        try {
            PaimonConfig config = new PaimonConfig();
            config.setWarehouse(Files.createDirectories(temp.resolve("init-wh")).toString());
            config.setDiskTmpDir(Files.createDirectories(temp.resolve("init-spill")).toString());
            config.setDatabase("default");
            config.setEnableMetrics(true);
            service =
                    new PaimonService(
                            config,
                            mock(Log.class),
                            () -> {
                                throw new IllegalStateException("secret-init-token");
                            },
                            List.of());
            assertDoesNotThrow(service::init);
            assertNull(field(service, "metrics"));
            String ownerPrefix = ((String) field(service, "serviceWriterOwner")).substring(0, 8);
            String msg =
                    warns.stream()
                            .filter(w -> w != null && w.contains("event=init_failed"))
                            .findFirst()
                            .orElseThrow();
            assertTrue(msg.contains("[paimon-metrics] event=init_failed"), msg);
            assertTrue(msg.contains("owner=" + ownerPrefix), msg);
            assertTrue(msg.contains("errorType=java.lang.IllegalStateException"), msg);
            assertFalse(msg.contains("secret-init-token"), msg);
        } finally {
            if (service != null) service.close();
            TapLogger.setLogListener(previous);
        }
    }
}
