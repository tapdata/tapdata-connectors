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
import java.util.function.Consumer;
import java.util.function.Supplier;

/** One ordered drain per channel. Neither callbacks nor snapshot reads run under queue locks. */
final class PaimonMetricsDispatcher implements AutoCloseable {
    private final ServiceLifetimeStats stats;
    private final Channel engine;
    private final Channel task;
    private final List<Channel> mailboxes = new ArrayList<>();
    private volatile Log taskLog;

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
        // Prestart outside publication and mailbox locks. A later startup failure must
        // leave no launcher threads behind for this unpublished dispatcher.
        List<Channel> channels = new ArrayList<>(mailboxes);
        channels.add(engine);
        channels.add(task);
        try {
            for (Channel channel : channels) channel.launcher.prestartCoreThread();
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

    @Override
    public void close() {
        taskLog = null;
        engine.finish();
        task.finish();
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
        final Object mailboxLock = new Object();
        final ArrayDeque<Command> queue = new ArrayDeque<>();
        final ScheduledThreadPoolExecutor launcher;
        final ThreadPoolExecutor executor;
        final int capacity;
        final int headroom;
        final AtomicLong dropped;
        final long retryMs;
        PaimonMetricsSink sink;
        Supplier<PaimonMetricsRegistry.Snapshot> snapshots;
        boolean scheduled;
        boolean closing;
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
                }
                if (!requestDrain()) return;
            }
            launcher.execute(this::launch);
        }

        // For TapLog this same monitor protects the watermark test, eviction and enqueue.
        boolean reserve(boolean priority) {
            if (!priority) return queue.size() < capacity - headroom;
            if (queue.size() < capacity) return true;
            for (Iterator<Command> it = queue.iterator(); it.hasNext(); ) {
                if (!it.next().priority) {
                    it.remove();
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
            Drain work = new Drain();
            try {
                executor.execute(work);
            } catch (Throwable failure) {
                MetricsGuard.nonFatal(failure);
                // With core=0 even a failed execute can leave work in the queue.
            }
            // An idle worker counted by execute may exit and fail to start its replacement.
            // Only entry into this specific drain acknowledges the reservation.
            work.scheduleConfirmation();
        }

        private final class Drain implements Runnable {
            private boolean entered;
            private ScheduledFuture<?> confirmation;

            @Override
            public void run() {
                synchronized (this) {
                    entered = true;
                    if (confirmation != null) confirmation.cancel(false);
                }
                drain();
            }

            synchronized void scheduleConfirmation() {
                if (!entered) {
                    confirmation = launcher.schedule(this::confirm, retryMs, TimeUnit.MILLISECONDS);
                }
            }

            private void confirm() {
                synchronized (mailboxLock) {
                    // Closing still needs its final drain until the worker shuts down.
                    if (!scheduled || executor.isShutdown()) return;
                }
                synchronized (this) {
                    if (entered) return;
                    if (!executor.remove(this) && executor.getPoolSize() != 0) {
                        // Already taken by a worker that has not yet reached run().
                        scheduleConfirmation();
                        return;
                    }
                }
                stats.metricsInternalErrors.incrementAndGet();
                launch();
            }
        }

        void finish() {
            synchronized (mailboxLock) {
                if (closing) return;
                closing = true;
                // A healthy mailbox must deliver queued lifecycle callbacks in FIFO order.
                // A failed one skips the remaining retry delay for its final snapshot.
                if (snapshots != null) {
                    reconcileEpoch++;
                    retryAt = System.nanoTime();
                    backoff = retryMs;
                }
                if (!requestDrain()) return;
            }
            launcher.execute(this::launch);
        }

        void drain() {
            for (; ; ) {
                Command command = null;
                long epoch;
                boolean finalBarrier;
                synchronized (mailboxLock) {
                    epoch = reconcileEpoch;
                    finalBarrier = closing && queue.isEmpty();
                    long delay = retryAt - System.nanoTime();
                    if (finalBarrier && snapshots != null && delay > 0) {
                        waitForRetry(delay);
                        continue;
                    }
                    if (!finalBarrier) {
                        if (!needsReconcile || closing || delay > 0) {
                            command = queue.pollFirst();
                            if (command == null) {
                                if (!needsReconcile) {
                                    scheduled = false;
                                    return;
                                }
                                waitForRetry(delay);
                                continue;
                            }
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
                    if (snapshots != null && !reconcile(epoch)) continue;
                    MetricsGuard.run(stats.sinkFailures, sink::close);
                    sink = null;
                    snapshots = null;
                    executor.shutdown();
                    launcher.shutdown();
                    return;
                } else {
                    reconcile(epoch);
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
