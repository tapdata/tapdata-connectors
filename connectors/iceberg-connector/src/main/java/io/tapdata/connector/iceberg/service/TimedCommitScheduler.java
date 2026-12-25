package io.tapdata.connector.iceberg.service;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Single daemon thread that periodically asks the owner to commit tables whose {@code commitIntervalMs}
 * has elapsed, so low-traffic tables do not wait for the next event batch.
 *
 * <p>The first failure stops further ticks; it is reported once through {@code onFailure} and the owner
 * is expected to record it as its sticky failure.
 */
final class TimedCommitScheduler {

    interface CommitDueTables {
        void run() throws Exception;
    }

    private final long commitIntervalMs;
    private final BooleanSupplier shouldRun;
    private final CommitDueTables action;
    private final Consumer<Exception> onFailure;
    private final AtomicReference<Exception> failure = new AtomicReference<>();
    private ScheduledExecutorService executor;

    TimedCommitScheduler(
            long commitIntervalMs,
            BooleanSupplier shouldRun,
            CommitDueTables action,
            Consumer<Exception> onFailure) {
        this.commitIntervalMs = commitIntervalMs;
        this.shouldRun = shouldRun;
        this.action = action;
        this.onFailure = onFailure;
    }

    void start() {
        long pollMs = Math.max(25L, Math.min(1000L, commitIntervalMs / 4L));
        ScheduledExecutorService created =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "iceberg-timed-commit");
                            t.setDaemon(true);
                            return t;
                        });
        this.executor = created;
        created.scheduleAtFixedRate(this::tick, pollMs, pollMs, TimeUnit.MILLISECONDS);
    }

    void shutdown() {
        ScheduledExecutorService running = this.executor;
        this.executor = null;
        if (running == null) {
            return;
        }
        running.shutdownNow();
        try {
            running.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void tick() {
        if (failure.get() != null || !shouldRun.getAsBoolean()) {
            return;
        }
        try {
            action.run();
        } catch (Exception e) {
            if (failure.compareAndSet(null, e)) {
                onFailure.accept(e);
            }
        }
    }
}
