package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import io.tapdata.entity.schema.TapTable;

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

/** Shared only by the writers of one target. No worker, timer or offset ownership. */
public final class DorisWriteCoordinator {
    private static final int WINDOW_MS = 2;
    private final Map<TapTable, Group> tails = new IdentityHashMap<>();
    private volatile boolean stopped;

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
        if (group == null) return await(previous);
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

    private RespContent await(Group group) throws Exception {
        try {
            // Even an interrupted follower owns rows in this request. The loader checks
            // the interrupted flag again before acknowledging its own call.
            return group.result.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Error) throw (Error) cause;
            throw (Exception) cause;
        }
    }

    public void stop() {
        stopped = true;
    }

    private void checkRunning() {
        if (stopped) throw new IllegalStateException("Doris connector stopped");
    }
}
