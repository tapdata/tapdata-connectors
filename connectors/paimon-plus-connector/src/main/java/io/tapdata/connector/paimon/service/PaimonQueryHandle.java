package io.tapdata.connector.paimon.service;

import org.apache.flink.core.execution.JobClient;

import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** The command owns callbacks. The worker owns Flink resources, even after the caller returns. */
final class PaimonQueryHandle {
    private final PaimonQueryLimits limits;
    private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, task -> {
        Thread thread = new Thread(task, "paimon-query-deadline");
        thread.setDaemon(true);
        thread.setContextClassLoader(null);
        return thread;
    });
    private volatile Throwable failure;
    private volatile JobClient job;
    private final java.util.Deque<PaimonStopController.CheckedRunnable> unclosed = new java.util.ArrayDeque<>();
    private volatile CompletableFuture<?> terminal = CompletableFuture.completedFuture(null);
    private final AtomicBoolean cancellationSent = new AtomicBoolean();
    private boolean finished;
    private Runnable delivery;
    private Object result;
    private final Consumer<Object> consumer;

    PaimonQueryHandle(PaimonQueryLimits limits, Consumer<Object> consumer) {
        this.limits = limits;
        this.consumer = consumer;
    }

    void register() throws Exception {
        limits.check();
        limits.registerCancel(this::cancel);
        long wait = limits.remainingNanos();
        if (wait != Long.MAX_VALUE) timer.schedule(() -> {
            try { limits.check(); } catch (Exception e) { fail(e); }
        }, wait, TimeUnit.NANOSECONDS);
        check();
    }

    void bind(JobClient client) {
        terminal = client.getJobExecutionResult().handle((value, error) -> {
            if (error != null) {
                Throwable failure = error;
                for (Throwable cause = error; cause != null; cause = cause.getCause()) {
                    if (cause instanceof PaimonQueryGuard.Exceeded) {
                        PaimonQueryGuard.Exceeded exceeded = (PaimonQueryGuard.Exceeded) cause;
                        failure = limits.exceeded(exceeded.parameter, exceeded.limit).initCause(cause);
                        break;
                    }
                    if (cause instanceof IllegalArgumentException && failure == error) failure = cause;
                }
                fail(failure);
            }
            return null;
        });
        job = client;
        if (failure != null) cancelJob();
    }

    private void cancelJob() {
        JobClient client = job;
        if (client != null && !terminal.isDone() && cancellationSent.compareAndSet(false, true)) {
            CompletableFuture.runAsync(() -> {
                try {
                    client.cancel().whenComplete((v, e) -> { if (e != null) suppress(e); });
                } catch (Throwable e) { suppress(e); }
            });
        }
    }

    void cancel() { fail(new CancellationException("Paimon query cancelled")); }

    private void suppress(Throwable other) {
        if (failure != null && other != failure) failure.addSuppressed(other);
    }

    void fail(Throwable cause) {
        synchronized (this) {
            if (finished || failure != null) return;
            failure = cause;
            delivery = null;
            notifyAll();
        }
        cancelJob();
    }

    void check() throws Exception {
        Throwable cause = failure;
        if (cause instanceof Exception) throw (Exception) cause;
        if (cause instanceof Error) throw (Error) cause;
        if (cause != null) throw new IllegalStateException(cause);
        limits.check();
    }

    void columns(List<Map<String, String>> columns) throws Exception {
        send(() -> limits.publishColumns(columns));
    }

    void publish(Object batch) throws Exception {
        send(() -> {
            if (consumer == null) result = batch;
            else consumer.accept(batch);
        });
    }

    private synchronized void send(Runnable callback) throws Exception {
        check();
        delivery = callback;
        notifyAll();
        while (delivery != null && failure == null) wait();
        check();
    }

    Object receive() throws Exception {
        try {
            while (true) {
                Runnable callback;
                synchronized (this) {
                    while (!finished && failure == null && delivery == null) wait();
                    check();
                    if (finished) return result;
                    callback = delivery;
                }
                check();
                callback.run();
                synchronized (this) {
                    delivery = null;
                    notifyAll();
                }
            }
        } catch (Throwable cause) {
            fail(cause);
            if (cause instanceof InterruptedException) Thread.currentThread().interrupt();
            check();
            throw cause;
        }
    }

    void closeResource(PaimonStopController.CheckedRunnable close) {
        try { close.run(); }
        catch (Throwable error) {
            unclosed.add(close);
            if (failure == null) fail(error);
            else suppress(error);
        }
    }

    void release(PaimonStopResources.Scope scope) {
        if (unclosed.isEmpty()) scope.completed();
        else scope.recovery(() -> {
            while (!unclosed.isEmpty()) {
                unclosed.element().run();
                unclosed.remove();
            }
            scope.completed();
        });
    }

    void awaitTerminal() { terminal.join(); }

    synchronized void finish() {
        finished = true;
        timer.shutdownNow();
        notifyAll();
    }
}
