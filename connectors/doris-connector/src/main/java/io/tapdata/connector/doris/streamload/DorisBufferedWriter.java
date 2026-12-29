package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisExceptionCollector;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.apache.commons.lang3.exception.ExceptionUtils;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

import static io.tapdata.base.ConnectorBase.writeListResult;

/** One window per target table across engine threads. The thread triggering a flush does the PUT. */
final class DorisBufferedWriter implements AutoCloseable {
    private static final long MEMORY_BYTES = 128L << 20;
    private final DorisBatchOptions batch;
    private final TapConnectorContext context;
    private final DorisJdbcContext jdbc;
    private final DorisConfig config;
    private final MessageSerializer serializer;
    private final DorisStreamLoader loader;
    private final DorisWriteCoordinator coordinator;
    private final ScheduledThreadPoolExecutor timer;
    private final Map<String, Window> pending = new ConcurrentHashMap<>();
    // A failed snapshot is replayed by the engine. Keep its checkpoint barrier, not its payload.
    private final Map<String, Long> snapshotBarriers = new ConcurrentHashMap<>();
    // A table lock spans window changes. Only DDL and shutdown need exclusive access to all tables.
    private final Map<String, Object> tableLocks = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private volatile boolean closed;
    private final AtomicLong pendingBytes = new AtomicLong();

    private final class Window {
        final String id;
        final List<DorisBatch> partsForTable = new ArrayList<>();
        final long sequence;
        List<DorisBatch> requests;
        Exception terminalFailure;
        int nextRequest;
        int nextRow;
        final long started = System.nanoTime();
        final ScheduledFuture<?> deadline;
        DorisWindowFile file;
        long bytes;
        int rows;
        int loads;
        int bound;
        int tableChanges;
        int columnChanges;
        int capacitySplits;
        final boolean synchronous;
        boolean updatesOnly;

        Window(String id) {
            this.id = id;
            Long barrier = snapshotBarriers.get(id);
            sequence = barrier == null ? coordinator.opened() : barrier;
            synchronous = barrier != null;
            updatesOnly = !synchronous;
            deadline = barrier == null ? timer.scheduleWithFixedDelay(() -> timeout(this), batch.flushTimeoutSeconds,
                    batch.flushTimeoutSeconds, TimeUnit.SECONDS) : null;
        }

        boolean expired() {
            return System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(batch.flushTimeoutSeconds);
        }

        void close() {
            if (deadline != null) deadline.cancel(false);
            if (file != null) file.close();
        }

        DorisWindowFile.Part diskPart() {
            if (!batch.disk) return null;
            if (file == null) file = new DorisWindowFile(context.getLog());
            return file.new Part(serializer);
        }

        void add(DorisWriteSchema schema, TapRecordEvent event, Set<String> columns, byte[] data) {
            // INSERT and UPDATE are indistinguishable after serialization.
            updatesOnly &= event instanceof TapUpdateRecordEvent;
            DorisBatch part = partsForTable.isEmpty() ? null : partsForTable.get(partsForTable.size() - 1);
            if (part != null) {
                // Count all matching predicates. One boundary can have more than one cause.
                boolean tableChanged = !part.schema.equals(schema);
                boolean columnsChanged = !schema.aggregate() && !part.columns.equals(columns);
                boolean full = !part.canWrite(data.length);
                if (tableChanged) tableChanges++;
                if (columnsChanged) columnChanges++;
                if (full) capacitySplits++;
                if (tableChanged || columnsChanged || full) part = null;
            }
            if (part == null) {
                part = new DorisBatch(batch.flushSizeBytes, serializer, diskPart(), schema, columns);
                part.write(serializer.batchStart());
                partsForTable.add(part);
            }
            part.add(event, data);
            bytes += data.length;
            if (!batch.disk) pendingBytes.addAndGet(data.length);
            rows++;
        }
    }

    DorisBufferedWriter(TapConnectorContext context, DorisJdbcContext jdbc, DorisStreamLoader loader,
                        DorisWriteCoordinator coordinator) {
        this.loader = loader;
        this.coordinator = coordinator;
        batch = new DorisBatchOptions(context.getNodeConfig());
        this.context = context;
        this.jdbc = jdbc;
        context.getLog().info("[DorisBufferedWriter] flushSizeMB={} flushTimeoutSeconds={} minuteLimitMB={} cache={}",
                batch.flushSizeBytes >> 20, batch.flushTimeoutSeconds, batch.minuteLimitBytes >> 20,
                batch.disk ? "disk" : "memory");
        config = (DorisConfig) jdbc.getConfig();
        serializer = config.getWriteFormatEnum() == DorisConfig.WriteFormat.json ? new JsonSerializer() : new CsvSerializer();
        timer = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "Doris-Flush-Scheduler-" + Thread.currentThread().getId());
            thread.setDaemon(true);
            return thread;
        });
        timer.setRemoveOnCancelPolicy(true);
    }

    void writeRecord(List<TapRecordEvent> records, TapTable table,
                     Consumer<WriteListResult<TapRecordEvent>> notify) throws Throwable {
        lifecycle.readLock().lockInterruptibly();
        try {
            check();
            synchronized (tableLocks.computeIfAbsent(table.getId(), id -> new Object())) {
                check();
                coordinator.checkFlushError();
                if (records.stream().allMatch(event -> "CDC".equals(event.getInfo("syncStage")))) {
                    if (snapshotBarriers.containsKey(table.getId())) {
                        throw new IllegalStateException("Previous snapshot write has not succeeded");
                    }
                    notify.accept(append(records, table));
                } else {
                    notify.accept(writeSnapshot(records, table));
                }
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    // The engine owns snapshot progress. Untagged and mixed calls must also finish
    // before returning. Only flush this table, under its existing lock.
    private WriteListResult<TapRecordEvent> writeSnapshot(List<TapRecordEvent> records, TapTable table) throws Throwable {
        String id = table.getId();
        Window previous = pending.get(id);
        if (previous != null) flush(previous, "before-snapshot");
        snapshotBarriers.computeIfAbsent(id, ignored -> coordinator.opened());
        try {
            WriteListResult<TapRecordEvent> result = append(records, table);
            Window tail = pending.get(id);
            if (tail != null) flush(tail, "snapshot");
            check();
            coordinator.completed(snapshotBarriers.remove(id));
            return result;
        } finally {
            Window unsent = pending.get(id);
            if (unsent != null) discard(unsent);
        }
    }

    private WriteListResult<TapRecordEvent> append(List<TapRecordEvent> records, TapTable table) throws Throwable {
        DorisStreamLoader.Metrics metrics = new DorisStreamLoader.Metrics();
        DorisWriteSchema schema = new DorisWriteSchema(table, config);
        Window existing = pending.get(schema.tableId);
        if (existing != null && existing.requests != null) flush(existing, "write");
        for (TapRecordEvent event : records) {
            check();
            byte[] data = serializer.serialize(table, event, schema.aggregate());
            if (batch.minuteLimitBytes > 0) {
                while (!coordinator.reserve(data.length, batch.minuteLimitBytes)) {
                    // Never acquire a second table lock while holding this one.
                    Window current = pending.get(schema.tableId);
                    if (current != null) flush(current, "limit");
                    coordinator.checkFlushError();
                    check();
                    TimeUnit.MILLISECONDS.sleep(100);
                }
            }
            collect(schema, event, DorisStreamLoader.getDataColumns(event, table), data);
            metrics.increase(event);
        }
        WriteListResult<TapRecordEvent> result = writeListResult();
        metrics.writeIntoResultList(result);
        return result;
    }

    private void collect(DorisWriteSchema schema, TapRecordEvent event, Set<String> columns, byte[] data) throws Exception {
        Window current = pending.get(schema.tableId);
        if (current != null && current.bytes + data.length >= batch.flushSizeBytes) {
            flush(current, "bytes");
        } else if (current != null && current.expired()) {
            flush(current, "timer");
        }
        Window window = pending.computeIfAbsent(schema.tableId, Window::new);
        window.add(schema, event, columns, data);
        if (window.bytes >= batch.flushSizeBytes) flush(window, "bytes");
        else if (!batch.disk && pendingBytes.get() >= MEMORY_BYTES) flush(window, "memory");
    }

    private void timeout(Window window) {
        lifecycle.readLock().lock();
        try {
            if (closed) return;
            synchronized (tableLocks.get(window.id)) {
                if (closed || pending.get(window.id) != window || window.terminalFailure != null) return;
                try {
                    flush(window, "timer", true);
                } catch (Exception failure) {
                    // PDK job logs render placeholders only. An idle target may never enter engine retry.
                    context.getLog().warn("Doris scheduled flush failed, table={}\n{}", window.id,
                            ExceptionUtils.getStackTrace(failure));
                }
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void flush(Window window, String trigger) throws Exception {
        flush(window, trigger, false);
    }

    private void flush(Window window, String trigger, boolean scheduled) throws Exception {
        if (window.terminalFailure != null) throw window.terminalFailure;
        check();
        if (window.synchronous) {
            // Synchronous calls own every split up to the final acknowledgement.
            upload(window, trigger);
            return;
        }
        try {
            if (scheduled) context.configContext();
            upload(window, trigger);
        } catch (Exception failure) {
            boolean terminal = !DorisExceptionCollector.isRetryableWrite(failure);
            if (terminal) {
                // Retain the original exception and the checkpoint barrier, even on a final drain.
                window.terminalFailure = failure;
                window.deadline.cancel(false);
            }
            if (terminal || scheduled) coordinator.failed(window.sequence, failure);
            throw failure;
        }
    }

    private void upload(Window window, String trigger) throws Exception {
        if (window.requests == null) {
            if (window.file != null) window.file.seal();
            DorisBatchPlanner planner = new DorisBatchPlanner();
            List<DorisBatch> requests = planner.plan(window.partsForTable, jdbc, serializer,
                    batch.keepLastSameColumnUpdate && window.updatesOnly);
            int before = window.partsForTable.size();
            int bound = planner.lowerBoundLoads;
            window.requests = requests;
            window.partsForTable.clear();
            if (batch.keepLastSameColumnUpdate && window.rows > 1) {
                context.getLog().info("[DorisBufferedWriter] table={} inputRows={} collapsedRows={} retainedRows={} keepLastReason={}",
                        window.id, window.rows, planner.collapsedRows, window.rows - planner.collapsedRows,
                        window.updatesOnly ? planner.keepLastReason : "mixed-events");
            }
            context.getLog().info("[DorisBufferedWriter] table={} partsBeforeCompact={} partsAfterCompact={} "
                            + "repeatedKeyRows={} unsafeRows={} unverifiedRows={} greedyLoads={} savedLoads={} "
                            + "distinctKeys={} maxEventsPerKey={} maxEventsPerKeyAndColumns={} lowerBoundLoads={}",
                    window.id, before, requests.size(), planner.repeatedKeys, planner.unsafeRows, planner.unverifiedRows,
                    requests.size() + planner.savedRequests, planner.savedRequests, planner.distinctKeys,
                    planner.maxEventsPerKey, planner.maxEventsPerKeyAndColumns, bound);
            window.bound = bound;
        }
        // Keep sealed rows on failure. Resume at the first unconfirmed request.
        while (window.nextRequest < window.requests.size()) {
            DorisBatch original = window.requests.get(window.nextRequest);
            while (window.nextRow < original.rows()) {
                check();
                long max = coordinator.requestLimit(Long.MAX_VALUE);
                DorisBatch request = max == Long.MAX_VALUE || !(serializer instanceof JsonSerializer)
                        ? original : original.jsonPart(window.nextRow, max, serializer);
                window.loads++;
                loader.upload(request);
                window.nextRow += request.rows();
            }
            window.nextRequest++;
            window.nextRow = 0;
        }
        int bound = window.bound;
        List<DorisBatch> requests = window.requests;
        context.getLog().info("[DorisBufferedWriter] table={} rows={} loads={} tableChanges={} columnChanges={} "
                        + "capacitySplits={} elapsedMs={} trigger={} bytes={} cache={} "
                        + "actualLoads={} lowerBoundLoads={} optimizationGap={} planGap={} extraAttempts={}",
                window.id, window.rows, window.loads, window.tableChanges, window.columnChanges,
                window.capacitySplits, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - window.started),
                trigger, window.bytes, batch.disk ? "disk" : "memory", window.loads, bound,
                bound < 0 ? -1 : window.loads - bound, bound < 0 ? -1 : requests.size() - bound,
                window.loads - requests.size());
        discard(window);
        if (!window.synchronous) coordinator.completed(window.sequence);
    }

    private void discard(Window window) {
        window.close();
        pending.remove(window.id);
        if (!batch.disk) pendingBytes.addAndGet(-window.bytes);
    }

    void drain() {
        lifecycle.writeLock().lock();
        try {
            List<Window> windows = new ArrayList<>(pending.values());
            windows.sort(Comparator.comparingLong(window -> window.sequence));
            for (Window window : windows) flush(window, "drain");
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new DorisRuntimeException("Cannot flush pending Doris writes", failure);
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    private void check() {
        if (closed || Thread.currentThread().isInterrupted()) throw new IllegalStateException("Doris write stopped");
    }

    @Override
    public void close() {
        closed = true;
        timer.shutdown();
        lifecycle.writeLock().lock();
        try {
            pending.values().forEach(Window::close);
            pending.clear();
            snapshotBarriers.clear();
            tableLocks.clear();
        } finally {
            lifecycle.writeLock().unlock();
        }
    }
}
