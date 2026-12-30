package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator.MicroBatchMetricsView;
import io.tapdata.connector.paimon.metrics.PaimonTableMetricsCollector.WindowStats;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.service.PaimonStopController.Terminal;
import io.tapdata.entity.logger.Log;

import org.apache.paimon.table.FileStoreTable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongSupplier;

/** Service-local coordinator. No worker ever needs a service/context monitor to finalize. */
public final class PaimonMetricsCoordinator {
    private static final int MAX_REPORTED_FAILURES = 128;

    enum State {
        NEW,
        RUNNING,
        STOPPING,
        TERMINAL_FROZEN,
        RESOURCES_CLOSED
    }

    public enum CallbackResult {
        SUCCESS,
        FAILED,
        PUBLISH_FAILED
    }

    final PaimonMetricsConfig config;
    final ServiceLifetimeStats stats;
    final AlertMetricsPolicy alerts;
    private final Set<Throwable> reportedFailures =
            Collections.newSetFromMap(new IdentityHashMap<>());
    // Guarded by reportedFailures. The service's first failure must survive FIFO eviction.
    private final ArrayDeque<Throwable> reportedFailureOrder = new ArrayDeque<>();
    private Throwable stickyFailure;
    private boolean stickyFailureReported;
    final PaimonMetricsRegistry registry;
    private final PaimonMetricsDispatcher dispatcher;
    private final String owner;
    private final LongSupplier nanoClock;
    private final long period;
    private final PaimonDualHistogram callbackLatency = new PaimonDualHistogram();
    private final Object callbackLock = new Object();
    private final Map<String, PaimonTableMetricsCollector> tables = new LinkedHashMap<>();
    private final ReentrantReadWriteLock lifecycleRwLock = new ReentrantReadWriteLock();
    private final AtomicInteger lifecycleDrainWip = new AtomicInteger();
    private final AtomicLong wakeVersion = new AtomicLong();
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);
    private volatile PaimonMicroBatchCoordinator batches;
    private volatile PaimonStopController stopController;
    private volatile Terminal pendingTerminal;
    private volatile boolean freezeRequested;
    private volatile boolean resourcesCloseRequested;
    private volatile boolean terminalFinalized;
    private volatile boolean resourcesClosed;
    private volatile Thread controlThread;
    private volatile boolean controlExited = true;
    private volatile PaimonMetricEvent terminalSummary;
    private long windowStart;
    private CallbackWindow callbacks;

    public PaimonMetricsCoordinator(
            PaimonMetricsConfig config,
            String warehouse,
            PaimonStopController controller,
            PaimonMicroBatchCoordinator batches,
            Log log,
            LongSupplier nanoClock,
            List<PaimonMetricsSink> sinks) {
        this.config = config;
        this.owner = controller.owner();
        this.stopController = controller;
        this.batches = batches;
        this.nanoClock = nanoClock;
        period = TimeUnit.SECONDS.toNanos(config.reportIntervalSeconds);
        windowStart = now();
        callbacks = new CallbackWindow();
        stats = new ServiceLifetimeStats(windowStart);
        alerts = new AlertMetricsPolicy(this);
        registry = new PaimonMetricsRegistry(owner, warehouse, config, stats);
        dispatcher =
                new PaimonMetricsDispatcher(
                        config, stats, log, registry::snapshotActiveMetrics, sinks);
    }

    public void start() {
        if (!config.enableMetrics || !state.compareAndSet(State.NEW, State.RUNNING)) return;
        controlExited = false;
        try {
            registry.bind(dispatcher, this::admit);
            registry.service.export(
                    "connectorService",
                    "offset_callback_duration_seconds",
                    Collections.emptyMap(),
                    (ReadOnlyHistogram) callbackLatency::snapshot);
            exportResult("success", stats.offsetCallbacksSucceeded);
            exportResult("failed", stats.offsetCallbacksFailed);
            exportResult("publish_failed", stats.offsetCallbackPublishFailed);
            controlThread =
                    MetricsThreads.create(
                            this::controlLoop,
                            "metricsControlThread-"
                                    + owner.substring(0, Math.min(8, owner.length())));
            controlThread.start();
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            stats.metricsInternalErrors.incrementAndGet();
            state.set(State.NEW);
            controlThread = null;
            controlExited = true;
            onResourcesClosed();
        }
    }

    private void exportResult(String result, AtomicLong counter) {
        registry.service.export(
                "connectorService",
                "offset_callbacks_total",
                Collections.singletonMap("result", result),
                (ReadOnlyCounter) counter::get);
    }

    public void stopping() {
        state.compareAndSet(State.RUNNING, State.STOPPING);
    }

    public PaimonTableMetricsCollector openTable(String key, FileStoreTable table) {
        return MetricsGuard.get(
                stats.metricsInternalErrors,
                () -> {
                    TableMetricCapabilities capabilities =
                            new TableMetricCapabilities(
                                    table.bucketMode(),
                                    !table.primaryKeys().isEmpty(),
                                    table.coreOptions().writeOnly(),
                                    table.coreOptions().numSortedRunCompactionTrigger());
                    return openTable(key, capabilities);
                },
                null);
    }

    PaimonTableMetricsCollector openTable(String key, TableMetricCapabilities capabilities) {
        AtomicReference<PaimonTableMetricsCollector> created = new AtomicReference<>();
        admit(
                () -> {
                    PaimonMetricsRegistry.TableMetricScope scope = registry.openTable(key);
                    try {
                        created.set(new PaimonTableMetricsCollector(this, scope, capabilities));
                    } finally {
                        if (created.get() == null) scope.close();
                    }
                });
        return created.get();
    }

    void install(PaimonTableMetricsCollector table) {
        synchronized (tables) {
            tables.put(table.table, table);
        }
        stats.totalTablesOpened.incrementAndGet();
        notifyEarlierDeadline();
    }

    void detach(PaimonTableMetricsCollector table) {
        synchronized (tables) {
            // A close that lost admission to freeze must leave its buckets for the
            // terminal writer. Resource close clears the map after the final drain.
            if (!frozen() || terminalFinalized) tables.remove(table.table, table);
        }
    }

    private List<PaimonTableMetricsCollector> activeScopes() {
        synchronized (tables) {
            return new ArrayList<>(tables.values());
        }
    }

    public long now() {
        return nanoClock.getAsLong();
    }

    MicroBatchMetricsView peekMicroBatch(String tableKey) {
        PaimonMicroBatchCoordinator b = batches;
        return b == null ? MicroBatchMetricsView.EMPTY : b.peekMetricsSnapshot(tableKey);
    }

    private boolean frozen() {
        PaimonStopController stop = stopController;
        return freezeRequested || stop == null || stop.isFinished();
    }

    boolean tryEnterRead() {
        if (frozen() || state.get() == State.NEW) return false;
        lifecycleRwLock.readLock().lock();
        if (frozen()) {
            lifecycleRwLock.readLock().unlock();
            return false;
        }
        return true;
    }

    void exitRead() {
        lifecycleRwLock.readLock().unlock();
    }

    void admit(Runnable action) {
        if (!tryEnterRead()) return;
        try {
            MetricsGuard.run(stats.metricsInternalErrors, action);
        } finally {
            exitRead();
        }
    }

    public void diagnostic(String table, FailureStage stage, Throwable failure) {
        admit(
                () -> {
                    rememberFailure(failure);
                    alerts.diagnostic(table, stage, failure);
                });
    }

    void commitFailed(Throwable failure) {
        rememberFailure(failure);
    }

    // Tables can finish reporting in a different order from sticky failure registration.
    public void pinStickyFailure(Throwable failure) {
        if (failure == null) return;
        synchronized (reportedFailures) {
            stickyFailure = failure;
            if (reportedFailures.contains(failure)) stickyFailureReported = true;
        }
    }

    private void rememberFailure(Throwable failure) {
        if (failure == null) return;
        synchronized (reportedFailures) {
            if (failure == stickyFailure) stickyFailureReported = true;
            if (reportedFailures.contains(failure)) return;
            if (reportedFailures.size() >= MAX_REPORTED_FAILURES) {
                reportedFailures.remove(reportedFailureOrder.removeFirst());
            }
            reportedFailures.add(failure);
            reportedFailureOrder.addLast(failure);
        }
    }

    private boolean shouldReportTerminalFailure(Throwable failure) {
        synchronized (reportedFailures) {
            boolean reported =
                    failure != null
                            && ((failure == stickyFailure && stickyFailureReported)
                                    || reportedFailures.contains(failure));
            stickyFailure = null;
            stickyFailureReported = false;
            reportedFailures.clear();
            reportedFailureOrder.clear();
            return failure != null && !reported;
        }
    }

    public void callback(CallbackResult result, long nanos) {
        if (!tryEnterRead()) return;
        try {
            long ms = TimeUnit.NANOSECONDS.toMillis(Math.max(0L, nanos));
            stats.offsetCallbacksInvoked.incrementAndGet();
            callbackLatency.updateNanos(nanos);
            synchronized (callbackLock) {
                callbacks.samples.add(ms);
                switch (result) {
                    case SUCCESS:
                        callbacks.success++;
                        stats.offsetCallbacksSucceeded.incrementAndGet();
                        break;
                    case FAILED:
                        callbacks.failed++;
                        stats.offsetCallbacksFailed.incrementAndGet();
                        break;
                    case PUBLISH_FAILED:
                        callbacks.publishFailed++;
                        stats.offsetCallbackPublishFailed.incrementAndGet();
                        break;
                }
            }
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            stats.metricsInternalErrors.incrementAndGet();
        } finally {
            exitRead();
        }
    }

    private final class CallbackWindow {
        final WindowStats samples = new WindowStats(0, config.windowLatencyReservoirSize);
        long success, failed, publishFailed;
    }

    public void onTerminalFreezeRequested(Terminal terminal) {
        pendingTerminal = terminal;
        freezeRequested = true;
        LockSupport.unpark(controlThread);
    }

    public void notifyEarlierDeadline() {
        wakeVersion.incrementAndGet();
        LockSupport.unpark(controlThread);
    }

    /**
     * Per-policy deadline, published before unpark. A concurrent replacement wins over an old tick.
     */
    final class Deadline {
        private final AtomicReference<Due> pending = new AtomicReference<>();

        void arm(long at, Runnable fire) {
            pending.set(new Due(at, fire));
            notifyEarlierDeadline();
        }

        void cancel() {
            pending.set(null);
        }

        long check(long now, long delay) {
            Due due = pending.get();
            if (due == null) return delay;
            if (due.at - now > 0) return Math.min(delay, due.at - now);
            if (pending.compareAndSet(due, null)) admit(due.fire);
            return delay;
        }
    }

    private static final class Due {
        final long at;
        final Runnable fire;

        Due(long at, Runnable fire) {
            this.at = at;
            this.fire = fire;
        }
    }

    private void controlLoop() {
        while (!frozen()) {
            long version = wakeVersion.get();
            long delay;
            try {
                long now = now();
                List<PaimonTableMetricsCollector> live = activeScopes();
                if (now - windowStart >= period) heartbeat(now, live);
                delay = period - (now - windowStart);
                for (PaimonTableMetricsCollector table : live) {
                    delay = table.commitDeadline.check(now, delay);
                    delay = table.compactionDeadline.check(now, delay);
                    delay = table.nextDelay(now, delay);
                }
                delay -= now() - now;
            } catch (Throwable failure) {
                MetricsGuard.nonFatal(failure);
                stats.metricsInternalErrors.incrementAndGet();
                delay = TimeUnit.MILLISECONDS.toNanos(100);
            }
            // A lock acquisition during computation may have consumed an unpark permit. No blocking
            // operations between this last version/predicate check and the actual park.
            if (delay <= 0 || version != wakeVersion.get() || frozen()) continue;
            LockSupport.parkNanos(this, delay);
            if (frozen()) break;
            Thread.interrupted();
            if (frozen()) break;
        }
        lifecycleRwLock.writeLock().lock();
        try {
            state.set(State.TERMINAL_FROZEN);
            Terminal terminal =
                    pendingTerminal != null ? pendingTerminal : stopController.terminal();
            MetricsGuard.run(
                    stats.metricsInternalErrors,
                    () -> {
                        String outcome =
                                terminal.retained
                                        ? "FAILED_RETAINED"
                                        : terminal.failure != null
                                                ? "FAILED"
                                                : terminal.discardedTables > 0
                                                        ? "SUCCESS_COMPACTION_DISCARDED"
                                                        : "SUCCESS";
                        long finishedAt =
                                MetricsGuard.get(
                                        stats.metricsInternalErrors,
                                        this::now,
                                        stats.startedAtNanos);
                        for (PaimonTableMetricsCollector table : activeScopes())
                            MetricsGuard.run(stats.metricsInternalErrors, table::flush);
                        if (shouldReportTerminalFailure(terminal.failure)) {
                            alerts.diagnostic(
                                    terminal.table == null ? MetricScopeId.SERVICE : terminal.table,
                                    FailureStage.STOP_CONTROL,
                                    terminal.failure);
                        }
                        terminalSummary =
                                event(
                                        EventType.SERVICE_STOP_SUMMARY,
                                        MetricScopeId.SERVICE,
                                        stats.summary(outcome, finishedAt));
                        dispatcher.publish(terminalSummary);
                    });
            terminalFinalized = true;
            MetricsGuard.run(stats.metricsInternalErrors, dispatcher::onTerminalFrozen);
        } finally {
            lifecycleRwLock.writeLock().unlock();
            controlExited = true;
            controlThread = null;
            drainCloseAsSingleConsumer();
        }
    }

    public void onResourcesClosed() {
        resourcesCloseRequested = true;
        LockSupport.unpark(controlThread);
        if (controlExited) drainCloseAsSingleConsumer();
    }

    private void drainCloseAsSingleConsumer() {
        if (lifecycleDrainWip.getAndIncrement() != 0) return;
        int missed = 1;
        do {
            if ((state.get() == State.NEW || terminalFinalized)
                    && resourcesCloseRequested
                    && !resourcesClosed) {
                boolean shouldCloseDispatcher = false;
                lifecycleRwLock.writeLock().lock();
                try {
                    if (!resourcesClosed) {
                        performResourceCloseLocked();
                        shouldCloseDispatcher = true;
                    }
                } finally {
                    lifecycleRwLock.writeLock().unlock();
                }
                // A late close may have to construct a new launcher thread.
                if (shouldCloseDispatcher) {
                    MetricsGuard.run(stats.metricsInternalErrors, dispatcher::close);
                }
            }
            missed = lifecycleDrainWip.addAndGet(-missed);
        } while (missed != 0);
    }

    private void performResourceCloseLocked() {
        for (PaimonTableMetricsCollector table : activeScopes()) table.close();
        synchronized (tables) {
            tables.clear();
        }
        MetricsGuard.run(stats.metricsInternalErrors, registry::close);
        batches = null;
        stopController = null;
        pendingTerminal = null;
        state.set(State.RESOURCES_CLOSED);
        resourcesClosed = true;
    }

    void emit(EventType type, String severity, String table, Map<String, Object> fields) {
        dispatcher.publish(
                new PaimonMetricEvent(
                        type, severity, owner, table, System.currentTimeMillis(), fields));
    }

    private PaimonMetricEvent event(EventType type, String table, Map<String, Object> fields) {
        return new PaimonMetricEvent(
                type, "INFO", owner, table, System.currentTimeMillis(), fields);
    }

    private void heartbeat(long now, List<PaimonTableMetricsCollector> live) {
        Map<PaimonTableMetricsCollector, MicroBatchMetricsView> views = new LinkedHashMap<>();
        for (PaimonTableMetricsCollector table : live) {
            if (frozen()) return;
            views.put(table, peekMicroBatch(table.table));
        }
        admit(
                () -> {
                    double seconds = (now - windowStart) / 1e9;
                    windowStart = now;
                    CallbackWindow callback;
                    synchronized (callbackLock) {
                        callback = callbacks;
                        callbacks = new CallbackWindow();
                    }
                    int active = 0, total = 0;
                    long records = 0,
                            emitted = 0,
                            buffered = 0,
                            commits = 0,
                            compactions = 0,
                            used = 0,
                            capacity = 0;
                    for (Map.Entry<PaimonTableMetricsCollector, MicroBatchMetricsView> entry :
                            views.entrySet()) {
                        PaimonTableMetricsCollector table = entry.getKey();
                        if (!table.installed()) continue;
                        table.flush();
                        total++;
                        MicroBatchMetricsView view = entry.getValue();
                        WindowStats window = table.rotate(now);
                        records += window.records();
                        emitted += window.emittedRows;
                        buffered += view.bufferedRecordCount;
                        commits += window.commitsInWindow;
                        compactions += window.compactionsInWindow;
                        KernelGaugeSnapshot g = table.gauges;
                        if (validBuffer(g)) {
                            used += g.bufferUsedBytes;
                            capacity += g.bufferTotalBytes;
                        }
                        long waiting = table.waitingTasks.get();
                        long running = table.runningTasks.get();
                        if (window.records() == 0
                                && view.bufferedRecordCount == 0
                                && !view.hasPendingCommit
                                && waiting == 0
                                && running == 0
                                && window.compactionsInWindow == 0) continue;
                        active++;
                        writeHeartbeat(table, window, view, g, now, waiting, running);
                    }
                    long alertCount = alerts.inWindow.getAndSet(0);
                    if (active == 0) return;
                    Map<String, Object> fields = new LinkedHashMap<>();
                    fields.put("windowSec", seconds);
                    fields.put("activeTables", active);
                    fields.put("totalTables", total);
                    fields.put("totalRecords", records);
                    fields.put("totalEmittedRows", emitted);
                    fields.put("totalTps", records / seconds);
                    fields.put("totalBufferedRecords", buffered);
                    fields.put("commitsInWindow", commits);
                    fields.put("compactionsInWindow", compactions);
                    fields.put("offsetCallbacksSucceeded", callback.success);
                    fields.put("offsetCallbacksFailed", callback.failed);
                    fields.put("offsetCallbackPublishFailed", callback.publishFailed);
                    fields.put("offsetCallbackP95Ms", p95(callback.samples.sorted()));
                    fields.put("alertsInWindow", alertCount);
                    fields.put("droppedEngineEvents", stats.droppedEngineEvents.get());
                    fields.put("droppedTaskLogs", stats.droppedTaskLogs.get());
                    fields.put("metricsInternalErrors", stats.metricsInternalErrors.get());
                    if (capacity > 0) {
                        fields.put("totalBufferUsedBytes", used);
                        fields.put("totalBufferTotalBytes", capacity);
                    }
                    dispatcher.publish(
                            event(EventType.SERVICE_HEARTBEAT, MetricScopeId.SERVICE, fields));
                });
    }

    private static long p95(long[] sorted) {
        return sorted.length == 0 ? 0 : sorted[(95 * sorted.length - 1) / 100];
    }

    private static boolean validBuffer(KernelGaugeSnapshot g) {
        return g != null && g.bufferTotalBytes > 0 && g.bufferUsedBytes >= 0;
    }

    private void writeHeartbeat(
            PaimonTableMetricsCollector table,
            WindowStats window,
            MicroBatchMetricsView view,
            KernelGaugeSnapshot g,
            long now,
            long waiting,
            long running) {
        double sec = (now - window.windowStartedNanos) / 1e9;
        long[] samples = window.sorted();
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("bucketMode", table.capabilities.bucketMode.name());
        fields.put("syncStage", window.stage().name());
        fields.put("windowSec", sec);
        fields.put("records", window.records());
        fields.put("emittedRows", window.emittedRows);
        fields.put("tps", sec > 0 ? window.records() / sec : 0.0);
        fields.put("ins", window.ins);
        fields.put("upd", window.upd);
        fields.put("del", window.del);
        fields.put("writeBatchP95Ms", p95(samples));
        fields.put("writeBatchMaxMs", samples.length == 0 ? 0 : samples[samples.length - 1]);
        fields.put("bufferedRecords", view.bufferedRecordCount);
        fields.put("accumulatedRecords", view.accumulatedRecordCount);
        fields.put("numWriters", g == null ? -1L : g.numWriters);
        fields.put("bufferPreemptDelta", window.bufferPreemptDelta);
        if (validBuffer(g)) {
            fields.put("bufferUsedBytes", g.bufferUsedBytes);
            fields.put("bufferTotalBytes", g.bufferTotalBytes);
            fields.put("bufferUsagePct", 100.0 * g.bufferUsedBytes / g.bufferTotalBytes);
        }
        if (table.capabilities.onlineCompaction
                && (window.compactionsInWindow > 0 || waiting > 0 || running > 0)) {
            fields.put("compactionsInWindow", window.compactionsInWindow);
            fields.put("waitingTasks", waiting);
            fields.put("runningTasks", running);
            fields.put("threadBusyPct", table.busyRatio() * 100.0);
            if (table.capabilities.level0Supported
                    && g != null
                    && g.maxLevel0FileCount >= 0
                    && now - g.sampledAtNanos
                            <= TimeUnit.MILLISECONDS.toNanos(config.maxSampleStalenessMs)) {
                fields.put("maxLevel0Files", g.maxLevel0FileCount);
            }
        }
        dispatcher.publish(event(EventType.WRITE_HEARTBEAT, table.table, fields));
    }
}
