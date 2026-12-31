package io.tapdata.connector.paimon.metrics;

import io.tapdata.entity.logger.Log;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** One ordered drain per channel. Neither callbacks nor snapshot reads run under queue locks. */
final class PaimonMetricsDispatcher implements AutoCloseable {
    private static final int MAX_FINAL_RECONCILE_ATTEMPTS = 3;
    private final ServiceLifetimeStats stats;
    private final Channel engine;
    private final Channel task;
    private final List<Channel> mailboxes = new ArrayList<>();
    private volatile Log taskLog;
    private volatile boolean terminalFrozen;

    PaimonMetricsDispatcher(
            PaimonMetricsConfig config,
            ServiceLifetimeStats stats,
            Log log,
            Supplier<PaimonMetricsRegistry.Snapshot> snapshots,
            List<PaimonMetricsSink> sinks) {
        this(config, stats, log, snapshots, sinks, new LogMetricsSink(), 60_000, 100);
    }

    PaimonMetricsDispatcher(
            PaimonMetricsConfig config,
            ServiceLifetimeStats stats,
            Log log,
            Supplier<PaimonMetricsRegistry.Snapshot> snapshots,
            List<PaimonMetricsSink> sinks,
            PaimonMetricsSink logger,
            long idleMs,
            long retryMs) {
        this.stats = stats;
        taskLog = log;
        engine =
                new Channel(
                        "engine",
                        logger,
                        config.engineLogQueueCapacity,
                        0,
                        stats.droppedEngineEvents,
                        null,
                        idleMs,
                        retryMs);
        task =
                new Channel(
                        "task",
                        NoopMetricsSink.INSTANCE,
                        config.taskLogQueueCapacity,
                        config.taskLogPriorityHeadroom,
                        stats.droppedTaskLogs,
                        null,
                        idleMs,
                        retryMs);
        for (PaimonMetricsSink sink : sinks) {
            mailboxes.add(
                    new Channel(
                            "sink-" + mailboxes.size(),
                            sink,
                            config.sinkMailboxCapacity,
                            0,
                            stats.sinkDroppedEvents,
                            snapshots,
                            idleMs,
                            retryMs));
        }
        if (log == null) {
            task.launcher.setKeepAliveTime(
                    Math.max(1L, Math.min(idleMs, retryMs * 2)), TimeUnit.MILLISECONDS);
            task.launcher.allowCoreThreadTimeOut(true);
        }
        // Prestart outside publication and mailbox locks. A later startup failure must
        // leave no launcher threads behind for this unpublished dispatcher.
        List<Channel> channels = new ArrayList<>(mailboxes);
        channels.add(engine);
        channels.add(task);
        try {
            for (Channel channel : channels) {
                if (channel != task || log != null) {
                    channel.launcher.prestartCoreThread();
                }
            }
        } catch (RuntimeException | Error failure) {
            for (Channel channel : channels) channel.launcher.shutdown();
            throw failure;
        }
    }

    void publish(PaimonMetricEvent event) {
        MetricsGuard.run(
                stats.metricsInternalErrors,
                () -> {
                    Command regular = new Command(0, false, sink -> sink.onEvent(event));
                    engine.offer(regular);
                    Log log = taskLog;
                    if (log != null
                            && event.deliverToTaskLog
                            && PaimonMetricEvent.taskAllowed(event.type)) {
                        task.offer(
                                new Command(
                                        0,
                                        event.priorityTaskLog,
                                        ignored -> LogMetricsSink.task(log, event)));
                    }
                    for (Channel box : mailboxes) box.offer(regular);
                });
    }

    void lifecycle(long version, Consumer<PaimonMetricsSink> callback) {
        Command command = new Command(version, false, callback);
        for (Channel box : mailboxes) box.offer(command);
    }

    void onTerminalFrozen() {
        finishLogs();
        // Retained resources may never close. Late close has its own unstarted thread.
        terminalFrozen = true;
        for (Channel box : mailboxes) {
            long idleMs = box.executor.getKeepAliveTime(TimeUnit.MILLISECONDS);
            box.launcher.setKeepAliveTime(
                    Math.max(1L, Math.min(idleMs, box.retryMs * 2)), TimeUnit.MILLISECONDS);
            box.launcher.allowCoreThreadTimeOut(true);
        }
    }

    private void finishLogs() {
        taskLog = null;
        engine.finish();
        task.finish();
    }

    @Override
    public void close() {
        finishLogs(); // Also covers rollback before the control thread started.
        for (Channel box : mailboxes) box.finish();
    }

    private static final class Command {
        final long version; // zero denotes an event, never removed by a lifecycle barrier
        final boolean priority;
        final Consumer<PaimonMetricsSink> callback;

        Command(long version, boolean priority, Consumer<PaimonMetricsSink> callback) {
            this.version = version;
            this.priority = priority;
            this.callback = callback;
        }
    }

    private final class Channel {
        private static final int MAX_CLOSE_LAUNCH_FAILURES = 3;
        final Object mailboxLock = new Object();
        final ArrayDeque<Command> queue = new ArrayDeque<>();
        int lowPriorityCount;
        final ScheduledThreadPoolExecutor launcher;
        final ThreadPoolExecutor executor;
        final int capacity;
        final int headroom;
        final AtomicLong dropped;
        final long retryMs;
        PaimonMetricsSink sink;
        Supplier<PaimonMetricsRegistry.Snapshot> snapshots;
        private Thread closeThread;
        private volatile Thread lastWorker;
        boolean scheduled;
        Drain activeDrain;
        boolean draining;
        boolean closing;
        int closeLaunchFailures;
        boolean needsReconcile;
        long reconcileEpoch;
        long lastReconciledVersion;
        long lastOffered;
        long retryAt;
        long backoff;

        Channel(
                String name,
                PaimonMetricsSink sink,
                int capacity,
                int headroom,
                AtomicLong dropped,
                Supplier<PaimonMetricsRegistry.Snapshot> snapshots,
                long idleMs,
                long retryMs) {
            this.sink = sink;
            this.capacity = capacity;
            this.headroom = headroom;
            this.dropped = dropped;
            this.snapshots = snapshots;
            this.retryMs = retryMs;
            // Construct during initialization so late close never inherits the caller's
            // thread locals, even indirectly via a replacement launcher or worker.
            if (snapshots != null) {
                closeThread =
                        MetricsThreads.create(this::runPostFreezeClose, "paimon-metrics-close-" + name);
            }
            // Thread construction can block in an inherited thread-local callback.
            launcher =
                    new ScheduledThreadPoolExecutor(
                            1, r -> MetricsThreads.create(r, "paimon-metrics-launcher-" + name));
            launcher.setRemoveOnCancelPolicy(true);
            executor =
                    new ThreadPoolExecutor(
                            0,
                            1,
                            idleMs,
                            TimeUnit.MILLISECONDS,
                            new ArrayBlockingQueue<>(1),
                            r -> MetricsThreads.create(r, "paimon-metrics-" + name));
        }

        void offer(Command c) {
            synchronized (mailboxLock) {
                if (closing) return;
                if (c.version != 0) {
                    if (c.version <= lastReconciledVersion) return;
                    // Registry producers release their leaf lock before dispatch. A gap requires a
                    // snapshot.
                    boolean gap = c.version != lastOffered + 1;
                    lastOffered = Math.max(lastOffered, c.version);
                    if (gap || queue.size() == capacity) {
                        if (queue.size() == capacity)
                            stats.lifecycleDispatchOverflows.incrementAndGet();
                        invalidate();
                    } else {
                        queue.addLast(c);
                    }
                } else {
                    if (!reserve(c.priority)) {
                        dropped.incrementAndGet();
                        return;
                    }
                    queue.addLast(c);
                    if (!c.priority) lowPriorityCount++;
                }
                // Leave post-freeze commands (including registry removals) in FIFO order
                // for finish(). The launcher may already have timed out.
                if (terminalFrozen || !requestDrain()) return;
            }
            launcher.execute(this::launch);
        }

        // For TapLog this same monitor protects the watermark test, eviction and enqueue.
        boolean reserve(boolean priority) {
            if (!priority) return queue.size() < capacity - headroom;
            if (queue.size() < capacity) return true;
            if (lowPriorityCount == 0) return false;
            for (Iterator<Command> it = queue.iterator(); it.hasNext(); ) {
                Command existing = it.next();
                if (existing.version == 0 && !existing.priority) {
                    it.remove();
                    lowPriorityCount--;
                    dropped.incrementAndGet();
                    return true;
                }
            }
            return false;
        }

        void invalidate() {
            queue.removeIf(c -> c.version != 0);
            reconcileEpoch++;
            if (!needsReconcile) {
                needsReconcile = true;
                backoff = retryMs;
                retryAt =
                        System.nanoTime() + (closing ? 0 : TimeUnit.MILLISECONDS.toNanos(backoff));
            }
        }

        // Called with mailboxLock. The reservation covers startup, retry and draining.
        boolean requestDrain() {
            if (scheduled) {
                mailboxLock.notify();
                return false;
            }
            scheduled = true;
            return true;
        }

        void launch() {
            Drain work;
            synchronized (mailboxLock) {
                if (!scheduled || draining || activeDrain != null || launcher.isShutdown()) return;
                work = new Drain();
                activeDrain = work;
            }
            try {
                executor.execute(work);
            } catch (Throwable failure) {
                MetricsGuard.nonFatal(failure);
                // With core=0 even a failed execute can leave work in the queue.
                if (executor.isShutdown()) executor.remove(work);
            }
            // An idle worker counted by execute may exit and fail to start its replacement.
            // Only entry into this specific drain acknowledges the reservation.
            if (!work.entered) work.scheduleConfirmation();
        }

        private final class Drain implements Runnable {
            private volatile boolean entered;
            private ScheduledFuture<?> confirmation;

            @Override
            public void run() {
                lastWorker = Thread.currentThread();
                synchronized (this) {
                    entered = true;
                    cancelConfirmation();
                }
                synchronized (mailboxLock) {
                    if (activeDrain != this || draining) return;
                    draining = true;
                }
                drain();
            }

            synchronized void cancelConfirmation() {
                if (confirmation != null) confirmation.cancel(false);
            }

            void scheduleConfirmation() {
                if (entered) return;
                synchronized (this) {
                    if (!entered && !launcher.isShutdown()) {
                        confirmation =
                                launcher.schedule(this::confirm, retryMs, TimeUnit.MILLISECONDS);
                    }
                }
            }

            private void confirm() {
                synchronized (mailboxLock) {
                    // Closing still needs its final drain until the worker shuts down.
                    if (!scheduled || launcher.isShutdown() || executor.isShutdown()) return;
                }
                synchronized (this) {
                    if (entered) return;
                    // processWorkerExit registers a replacement before the retiring thread
                    // dies. Read liveness first so a stale empty pool cannot span that handoff.
                    Thread retiring = lastWorker;
                    boolean retiringAlive = retiring != null && retiring.isAlive();
                    if (retiringAlive || executor.getPoolSize() != 0) {
                        scheduleConfirmation();
                        return;
                    }
                    // A replacement can register and dequeue this drain between the
                    // pool-size check and remove. It still owns the reservation.
                    if (!executor.remove(this) && executor.getPoolSize() != 0) {
                        scheduleConfirmation();
                        return;
                    }
                }
                boolean drainOnLauncher;
                boolean shutdownExecutor;
                synchronized (mailboxLock) {
                    if (activeDrain != this || draining || launcher.isShutdown()) return;
                    stats.metricsInternalErrors.incrementAndGet();
                    drainOnLauncher =
                            (closing || terminalFrozen)
                                    && ++closeLaunchFailures >= MAX_CLOSE_LAUNCH_FAILURES;
                    shutdownExecutor = closing;
                    if (drainOnLauncher) {
                        // Keep this reservation. Inherited thread state can reject every worker.
                        draining = true;
                    } else {
                        activeDrain = null;
                    }
                }
                if (drainOnLauncher) {
                    if (shutdownExecutor) executor.shutdown();
                    drain();
                    return;
                }
                launch();
            }
        }

        void finish() {
            Thread closer = null;
            boolean submit = false;
            boolean fastClose = false;
            synchronized (mailboxLock) {
                if (closing) return;
                closing = true;
                if (snapshots == null
                        && sink == NoopMetricsSink.INSTANCE
                        && queue.isEmpty()
                        && !scheduled
                        && !draining
                        && activeDrain == null) {
                    sink = null;
                    fastClose = true;
                } else {
                    // A healthy mailbox must deliver queued lifecycle callbacks in FIFO order.
                    // A failed one skips the remaining retry delay for its final snapshot.
                    if (snapshots != null) {
                        reconcileEpoch++;
                        retryAt = System.nanoTime();
                        backoff = retryMs;
                    }
                    closer = terminalFrozen ? closeThread : null;
                    closeThread = null;
                    if (closer != null) {
                        mailboxLock.notifyAll();
                    } else {
                        submit = requestDrain();
                        if (!submit && !draining) return; // Startup still needs confirmation.
                    }
                }
            }
            if (fastClose) {
                launcher.shutdown();
                executor.shutdown();
            } else if (closer != null) closer.start();
            else if (submit) launcher.execute(this::launch);
            else launcher.shutdown();
        }

        private void runPostFreezeClose() {
            launcher.shutdown();
            Drain orphan;
            for (; ; ) {
                synchronized (mailboxLock) {
                    if (sink == null) {
                        executor.shutdown();
                        return;
                    }
                    // An entered worker owns the final barrier and close.
                    if (draining) return;
                    Thread retiring = lastWorker;
                    if (executor.getPoolSize() == 0 && (retiring == null || !retiring.isAlive())) {
                        orphan = activeDrain;
                        if (orphan != null) orphan.cancelConfirmation();
                        activeDrain = new Drain();
                        scheduled = true;
                        draining = true;
                        break;
                    }
                    // A worker that already released its drain may be parked in getTask()
                    // for the full keep-alive. Wake it without interrupting an assigned drain.
                    if (activeDrain == null && !executor.isShutdown()) executor.shutdown();
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
                Thread.interrupted();
            }
            executor.shutdown();
            if (orphan != null) executor.remove(orphan);
            drain();
        }

        private void releaseDrain() {
            scheduled = false;
            draining = false;
            activeDrain = null;
        }

        private void drain() {
            int frozenFailures = 0;
            int finalFailures = 0;
            for (; ; ) {
                Command command = null;
                long epoch;
                boolean finalBarrier;
                synchronized (mailboxLock) {
                    // Once entered, this worker owns the close even if a callback blocks.
                    if (closing && !launcher.isShutdown()) launcher.shutdown();
                    epoch = reconcileEpoch;
                    finalBarrier = closing && queue.isEmpty();
                    long delay = retryAt - System.nanoTime();
                    if (finalBarrier && snapshots != null && delay > 0) {
                        waitForRetry(delay);
                        continue;
                    }
                    if (!finalBarrier) {
                        // Exhaustion stops retries, but queued events still drain. Leave
                        // needsReconcile set for finish() and its separate final barrier.
                        boolean retryReconcile =
                                needsReconcile && frozenFailures < MAX_FINAL_RECONCILE_ATTEMPTS;
                        if (!retryReconcile || closing || delay > 0) {
                            command = queue.pollFirst();
                            if (command == null) {
                                if (!retryReconcile) {
                                    releaseDrain();
                                    return;
                                }
                                waitForRetry(delay);
                                continue;
                            }
                            if (command.version == 0 && !command.priority) lowPriorityCount--;
                            if (command.version != 0
                                    && (needsReconcile
                                            || command.version <= lastReconciledVersion)) {
                                continue;
                            }
                        }
                    }
                }
                if (command != null) {
                    deliver(command);
                } else if (finalBarrier) {
                    if (snapshots != null
                            && !reconcile(epoch)
                            && ++finalFailures < MAX_FINAL_RECONCILE_ATTEMPTS) continue;
                    PaimonMetricsSink toClose;
                    synchronized (mailboxLock) {
                        toClose = sink;
                        sink = null;
                        snapshots = null;
                        releaseDrain();
                    }
                    if (toClose != null) MetricsGuard.run(stats.sinkFailures, toClose::close);
                    executor.shutdown();
                    return;
                } else {
                    boolean frozen = terminalFrozen;
                    if (!reconcile(epoch) && frozen) frozenFailures++;
                }
            }
        }

        private void waitForRetry(long delay) {
            try {
                TimeUnit.NANOSECONDS.timedWait(mailboxLock, delay);
            } catch (InterruptedException ignored) {
                // Recheck close and retry predicates.
            }
        }

        void deliver(Command command) {
            try {
                command.callback.accept(sink);
            } catch (Throwable failure) {
                MetricsGuard.nonFatal(failure);
                stats.sinkFailures.incrementAndGet();
                if (command.version != 0) {
                    synchronized (mailboxLock) {
                        invalidate();
                    }
                }
            }
        }

        boolean reconcile(long epoch) {
            try {
                PaimonMetricsRegistry.Snapshot snapshot = snapshots.get();
                sink.onReconcile(snapshot.snapshotVersion, snapshot.live);
                synchronized (mailboxLock) {
                    if (epoch != reconcileEpoch) return false;
                    lastReconciledVersion = snapshot.snapshotVersion;
                    lastOffered = Math.max(lastOffered, lastReconciledVersion);
                    needsReconcile = false;
                    queue.removeIf(c -> c.version != 0 && c.version <= lastReconciledVersion);
                    return true;
                }
            } catch (Throwable failure) {
                MetricsGuard.nonFatal(failure);
                stats.sinkFailures.incrementAndGet();
                synchronized (mailboxLock) {
                    if (epoch == reconcileEpoch) {
                        needsReconcile = true;
                        backoff = Math.min(5000, backoff * 2);
                        retryAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(backoff);
                    }
                    return false;
                }
            }
        }
    }
}
