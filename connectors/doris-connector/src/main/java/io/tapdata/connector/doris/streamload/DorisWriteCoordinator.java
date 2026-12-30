package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisExceptionCollector;
import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TreeSet;
import java.util.function.Consumer;

import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/** Coordinates overlapping writes, failed flushes and safe heartbeat offsets for one target. */
public final class DorisWriteCoordinator {
    private static final int WINDOW_MS = 2;
    private final Map<TapTable, Group> tails = new IdentityHashMap<>();
    // Collection windows can disappear while older PUTs are still running (A1, B, A2).
    // Scope ordering to the target table id, even when the engine rebuilds TapTable.
    private final Map<String, Map<Long, CompletableFuture<RespContent>>> keyTails = new HashMap<>();
    private final Set<CompletableFuture<RespContent>> awaitedKeys = new HashSet<>();
    private volatile boolean stopped;
    // The engine may retry on a different thread with a fresh loader.
    private final AtomicLong requestLimit = new AtomicLong(Long.MAX_VALUE);

    long requestLimit(long configured) {
        return Math.min(configured, requestLimit.get());
    }

    void rejected(DorisRequestLimit failure, long bytes) {
        if (failure.sent == bytes && failure.limit > 0 && failure.limit < bytes) {
            requestLimit.accumulateAndGet(failure.limit, Math::min);
        }
    }

    static final class Group {
        final DorisBatch batch;
        final Set<String> columns;
        final Set<Long> keys = new HashSet<>();
        final CompletableFuture<RespContent> result = new CompletableFuture<>();
        boolean open;

        Group(DorisBatch batch, Set<String> columns, long key, boolean open) {
            this.batch = batch;
            this.columns = columns;
            keys.add(key);
            this.open = open;
        }

        boolean add(Set<String> fields, long key, DorisBatch other) {
            if (!open || keys.contains(key) || !columns.equals(fields) || !batch.appendJson(other)) return false;
            keys.add(key);
            return true;
        }
    }

    RespContent send(TapTable table, Set<String> columns, long key, DorisBatch batch,
                     Callable<RespContent> upload) throws Exception {
        String id = table.getId();
        CompletableFuture<RespContent> current = new CompletableFuture<>();
        CompletableFuture<RespContent> predecessor;
        synchronized (this) {
            checkRunning();
            predecessor = keyTails.computeIfAbsent(id, ignored -> new HashMap<>()).put(key, current);
            if (predecessor != null) awaitedKeys.add(predecessor);
        }
        try {
            // Wait outside the monitor, before joining any group. Followers retain their
            // own key until the shared PUT finishes. Never break the chain on interrupt.
            if (predecessor != null) await(predecessor);
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Doris write interrupted");
            RespContent response = sendGroup(table, columns, key, batch, upload);
            current.complete(response);
            return response;
        } catch (Exception | Error failure) {
            current.completeExceptionally(failure);
            throw failure;
        } finally {
            synchronized (this) {
                if (predecessor != null) awaitedKeys.remove(predecessor);
                Map<Long, CompletableFuture<RespContent>> keys = keyTails.get(id);
                if (keys != null && keys.remove(key, current) && keys.isEmpty()) keyTails.remove(id);
            }
        }
    }

    private RespContent sendGroup(TapTable table, Set<String> columns, long key, DorisBatch batch,
                                  Callable<RespContent> upload) throws Exception {
        Group previous;
        Group group;
        synchronized (this) {
            checkRunning();
            previous = tails.get(table);
            if (previous != null && previous.add(columns, key, batch)) {
                group = null;
            } else {
                group = new Group(batch, columns, key, previous != null);
                tails.put(table, group);
            }
        }
        if (group == null) return await(previous.result);
        try {
            // A lone writer never waits. Under contention use only the beginning of
            // the preceding PUT as a collection window, never its entire network timeout.
            if (previous != null) {
                try {
                    previous.result.get(WINDOW_MS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException | ExecutionException ignored) {
                    // Independent PUTs have independent results.
                } finally {
                    synchronized (this) {
                        group.open = false;
                    }
                }
            }
            checkRunning();
            RespContent response = upload.call();
            checkRunning();
            group.result.complete(response);
            return response;
        } catch (Exception | Error failure) {
            group.result.completeExceptionally(failure);
            throw failure;
        } finally {
            synchronized (this) {
                tails.remove(table, group);
            }
        }
    }

    private RespContent await(CompletableFuture<RespContent> result) throws Exception {
        try {
            // Even an interrupted follower owns rows in this request. The loader checks
            // the interrupted flag again before acknowledging its own call.
            return result.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Error) throw (Error) cause;
            throw (Exception) cause;
        }
    }

    // A heartbeat covers every loader, including tables that are still uploading.
    private final TreeSet<Long> pending = new TreeSet<>();
    private final Map<Object, TapCallbackOffset> positions = new LinkedHashMap<>();
    private final Map<Object, TapCallbackOffset> ready = new LinkedHashMap<>();
    private final Map<Long, Exception> failures = new LinkedHashMap<>();
    private long minute;
    private long admittedBytes;
    private long sequence;
    private long barrier;
    private Consumer<Object> callback;

    public synchronized void control(HeartbeatEvent event, Consumer<Object> callback) {
        Object ids = event.getInfo("nodeIds");
        Object offset = event.getInfo("streamOffset");
        Object sourceTime = event.getInfo("sourceTime");
        if (stopped || callback == null || offset == null || !(sourceTime instanceof Long)
                || !(ids instanceof List) || ((List<?>) ids).isEmpty()
                || !"CDC".equals(String.valueOf(event.getInfo("syncStage")))) return;
        this.callback = callback;
        List<?> path = new ArrayList<>((List<?>) ids);
        positions.put(path.get(0), new TapCallbackOffset().streamOffset(offset).syncStage("CDC")
                .sourceTime((Long) sourceTime).eventTime(event.getReferenceTime()).nodeIds(path));
        if (pending.isEmpty()) checkpoint();
    }

    synchronized boolean reserve(int bytes, long limit) {
        long now = System.currentTimeMillis() / 60000;
        if (minute != now) {
            minute = now;
            admittedBytes = 0;
        }
        if (admittedBytes > 0 && admittedBytes + bytes > limit) return false;
        admittedBytes += bytes;
        return true;
    }

    synchronized void failed(long id, Exception error) {
        if (pending.contains(id)) failures.put(id, error);
    }

    synchronized void checkFlushError() throws Exception {
        if (failures.isEmpty()) return;
        // An earlier retryable outage must not mask a permanent error on another table.
        for (Exception failure : failures.values()) {
            if (!DorisExceptionCollector.isRetryableWrite(failure)) throw failure;
        }
        throw failures.values().iterator().next();
    }

    synchronized long opened() {
        checkRunning();
        pending.add(++sequence);
        return sequence;
    }

    synchronized void completed(long id) {
        failures.remove(id);
        pending.remove(id);
        checkpoint();
    }

    // Freeze the current heartbeat range so later windows cannot starve an earlier checkpoint.
    private void checkpoint() {
        if (stopped) return;
        while (true) {
            if (ready.isEmpty()) {
                if (positions.isEmpty()) return;
                barrier = sequence;
                ready.putAll(positions);
                positions.clear();
            }
            if (!pending.isEmpty() && pending.first() <= barrier) return;
            ready.values().forEach(callback);
            ready.clear();
        }
    }

    public synchronized void stop() {
        stopped = true;
        // Queued writers own no HTTP request to cancel. Wake them without
        // allowing a successor to pass a request that is still in flight.
        IllegalStateException failure = new IllegalStateException("Doris connector stopped");
        awaitedKeys.forEach(predecessor -> predecessor.completeExceptionally(failure));
    }

    private void checkRunning() {
        if (stopped) throw new IllegalStateException("Doris connector stopped");
    }
}
