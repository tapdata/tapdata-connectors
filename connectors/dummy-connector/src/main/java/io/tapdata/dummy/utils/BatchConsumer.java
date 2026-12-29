package io.tapdata.dummy.utils;

import io.tapdata.dummy.IBatchConsumer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * @author <a href="mailto:harsen_lin@163.com">Harsen</a>
 * @version v1.0 2022/7/10 15:33 Create
 */
public class BatchConsumer<T> implements IBatchConsumer<T> {
    private final int batchSize;
    private final Consumer<List<T>> batchConsumer;
    private List<T> dataLists = new ArrayList<>();
    private final Thread timeoutPushTh;
    private long lastTimes = System.currentTimeMillis();
    private boolean closed;
    private Throwable timeoutFailure;

    public BatchConsumer(int batchSize, long timeout, Consumer<List<T>> batchConsumer) {
        this.batchSize = batchSize;
        this.batchConsumer = batchConsumer;
        this.timeoutPushTh = new Thread(() -> runTimer(timeout));
        timeoutPushTh.start();
    }

    private synchronized void runTimer(long timeout) {
        try {
            while (!closed) {
                long remaining = timeout - (System.currentTimeMillis() - lastTimes);
                if (remaining <= 0) {
                    flush();
                    remaining = timeout;
                }
                wait(Math.max(1, remaining));
            }
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException | Error failure) {
            timeoutFailure = failure;
        }
    }

    private void checkTimeoutFailure() {
        if (timeoutFailure == null) return;
        Throwable failure = timeoutFailure;
        // A subsequent try-with-resources close must not suppress the same exception onto itself.
        timeoutFailure = null;
        if (failure instanceof Error) throw (Error) failure;
        throw (RuntimeException) failure;
    }

    @Override
    public synchronized void accept(T t) {
        checkTimeoutFailure();
        if (closed) throw new IllegalStateException("Batch consumer is closed");
        dataLists.add(t);
        if (dataLists.size() >= batchSize) {
            flush();
        }
    }

    private void flush() {
        if (!dataLists.isEmpty()) {
            try {
                batchConsumer.accept(dataLists);
            } catch (RuntimeException | Error failure) {
                closed = true;
                notifyAll();
                throw failure;
            }
            dataLists = new ArrayList<>();
        }
        lastTimes = System.currentTimeMillis();
    }

    @Override
    public void close() throws IOException {
        try {
            synchronized (this) {
                checkTimeoutFailure();
                if (!closed) {
                    closed = true;
                    notifyAll();
                    flush();
                }
            }
        } finally {
            awaitTimer();
        }
    }

    private void awaitTimer() {
        // A caller holding our monitor across close must release it before the timer can exit.
        if (Thread.holdsLock(this)) return;
        boolean interrupted = false;
        while (timeoutPushTh.isAlive()) {
            try {
                timeoutPushTh.join();
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }
}
