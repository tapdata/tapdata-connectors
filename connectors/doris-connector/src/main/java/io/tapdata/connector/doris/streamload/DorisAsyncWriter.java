package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static io.tapdata.base.ConnectorBase.writeListResult;

/** Collect and flush independently per table. Confirm a control position only after all prior writes. */
public final class DorisAsyncWriter implements AutoCloseable {
    private static final int UPLOAD_THREADS = 12;
    private static final long MEMORY_BYTES = 128L << 20;
    private final DorisBatchOptions batch;
    private final TapConnectorContext context;
    private final Consumer<Object> callback;
    private final DorisConfig config;
    private final DorisJdbcContext jdbc;
    private final MessageSerializer serializer;
    private final ThreadLocal<DorisStreamLoader> uploader;
    private final ConcurrentLinkedQueue<DorisStreamLoader> loaders = new ConcurrentLinkedQueue<>();
    private final ExecutorService uploads;
    private final Object confirmation = new Object();
    private final AtomicLong requestLimit = new AtomicLong(Long.MAX_VALUE);
    private static final Comparator<Window> BY_SIZE = Comparator.comparingLong(w -> w.bytes);
    private final ScheduledThreadPoolExecutor worker;
    private final Map<String, Window> pending = new LinkedHashMap<>();
    private final Map<String, Window> uploading = new ConcurrentHashMap<>();
    private final Map<String, TapCallbackOffset> positions = new LinkedHashMap<>();
    private CompletableFuture<Void> confirmed = CompletableFuture.completedFuture(null);
    private volatile boolean closed;
    private volatile Throwable failure;
    private long minute;
    private long admittedBytes;
    private long pendingBytes;

    private final class Window {
        final String id;
        final List<DorisBatch> partsForTable = new ArrayList<>();
        final CompletableFuture<Void> done = new CompletableFuture<>();
        final long started = System.nanoTime();
        final ScheduledFuture<?> deadline;
        DorisWindowFile file;
        long bytes;
        int rows;
        int loads;
        int tableChanges;
        int columnChanges;
        int capacitySplits;
        boolean updatesOnly = true;

        Window(String id) {
            this.id = id;
            deadline = worker.schedule(() -> timeout(this), batch.flushTimeoutSeconds, TimeUnit.SECONDS);
        }

        boolean expired() {
            return System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(batch.flushTimeoutSeconds);
        }

        void close() {
            deadline.cancel(false);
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
            pendingBytes += data.length;
            rows++;
        }
    }

    public DorisAsyncWriter(TapConnectorContext context, DorisJdbcContext jdbc) {
        batch = new DorisBatchOptions(context.getNodeConfig());
        this.context = context;
        this.jdbc = jdbc;
        callback = context.getFlushOffsetCallback();
        context.getLog().info("[DorisAsyncWriter] flushSizeMB={} flushTimeoutSeconds={} minuteLimitMB={} cache={}",
                batch.flushSizeBytes >> 20, batch.flushTimeoutSeconds, batch.minuteLimitBytes >> 20,
                batch.disk ? "disk" : "memory");
        config = (DorisConfig) jdbc.getConfig();
        serializer = config.getWriteFormatEnum() == DorisConfig.WriteFormat.json ? new JsonSerializer() : new CsvSerializer();
        // DorisStreamLoader holds request-local mutable state, so never share it across workers.
        uploader = ThreadLocal.withInitial(() -> {
            DorisStreamLoader loader = new DorisStreamLoader(jdbc, Boolean.TRUE.equals(config.getUseHTTPS())
                    ? HttpUtil.generationHttpClient() : new HttpUtil().getHttpClient(), context.getLog());
            loaders.add(loader);
            if (closed) loader.shutdown();
            return loader;
        });
        // The pool worker owns its loader across windows. Only that thread can clear its binding.
        uploads = Executors.newFixedThreadPool(UPLOAD_THREADS, workerTask -> daemon(() -> {
            try {
                workerTask.run();
            } finally {
                uploader.remove();
            }
        }, "doris-stream-load"));
        worker = new ScheduledThreadPoolExecutor(1, r -> daemon(r, "doris-window-timer"));
        worker.setRemoveOnCancelPolicy(true);
    }

    private static Thread daemon(Runnable r, String name) {
        Thread thread = new Thread(r, name);
        thread.setDaemon(true);
        return thread;
    }

    public synchronized boolean accept(List<TapRecordEvent> records, TapTable table,
                                       Consumer<WriteListResult<TapRecordEvent>> notify) throws Throwable {
        check();
        if (records.isEmpty()) return false;
        for (TapRecordEvent event : records) {
            // The engine owns snapshot offsets. Never return early for an untagged or mixed call.
            if (!"CDC".equals(event.getInfo("syncStage"))) {
                drain();
                return false;
            }
        }
        DorisStreamLoader.Metrics metrics = new DorisStreamLoader.Metrics();
        try {
            DorisWriteSchema schema = new DorisWriteSchema(table, config);
            Window current = pending.get(schema.tableId);
            if (current != null) {
                // Share the snapshot across calls and column splits in the same window.
                DorisWriteSchema previous = current.partsForTable.get(current.partsForTable.size() - 1).schema;
                if (previous.equals(schema)) schema = previous;
            }
            for (TapRecordEvent event : records) {
                check();
                byte[] data = serializer.serialize(table, event, schema.aggregate());
                reserve(data.length);
                collect(schema, event, DorisStreamLoader.getDataColumns(event, table), data);
                metrics.increase(event);
            }
            WriteListResult<TapRecordEvent> result = writeListResult();
            metrics.writeIntoResultList(result);
            notify.accept(result);
            return true;
        } catch (Throwable error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            fail(error);
            throw error;
        }
    }

    private void collect(DorisWriteSchema schema, TapRecordEvent event, Set<String> columns, byte[] data) {
        Window current = pending.get(schema.tableId);
        if (current != null && current.bytes + data.length >= batch.flushSizeBytes) {
            seal(current, "bytes");
        } else if (current != null && current.expired()) {
            seal(current, "timer");
        }
        Window window = pending.computeIfAbsent(schema.tableId, Window::new);
        window.add(schema, event, columns, data);
        if (window.bytes >= batch.flushSizeBytes) seal(window, "bytes");
        if (!batch.disk && pendingBytes >= MEMORY_BYTES) {
            // Keep a node heap guard without flushing all cold tables.
            seal(Collections.max(pending.values(), BY_SIZE), "memory");
        }
    }

    // Reserve serialized bytes before enqueueing so concurrent uploads share one minute's budget.
    private void reserve(int bytes) throws InterruptedException {
        if (batch.minuteLimitBytes == 0) return;
        while (true) {
            check();
            long now = System.currentTimeMillis();
            if (minute != now / 60000) {
                minute = now / 60000;
                admittedBytes = 0;
            }
            if (admittedBytes == 0 || admittedBytes + bytes <= batch.minuteLimitBytes) {
                admittedBytes += bytes;
                return;
            }
            if (!pending.isEmpty()) drain();
            else TimeUnit.MILLISECONDS.sleep(Math.min(100, 60000 - now % 60000));
        }
    }

    // A table's DML offset can overtake an earlier table that hasn't reached writeRecord yet.
    public synchronized void control(HeartbeatEvent event) {
        try {
            check();
        } catch (TapPdkRetryableEx e) {
            // Only write and drain can report this failure to PDK. Never advance the offset here.
            return;
        }
        Object offset = event.getInfo("streamOffset");
        Object sourceTime = event.getInfo("sourceTime");
        Object ids = event.getInfo("nodeIds");
        if (offset == null || !(sourceTime instanceof Long) || !(ids instanceof List)
                || ((List<?>) ids).isEmpty() || !"CDC".equals(String.valueOf(event.getInfo("syncStage")))) return;
        List<?> path = new ArrayList<>((List<?>) ids);
        positions.put(String.valueOf(path.get(0)), new TapCallbackOffset().streamOffset(offset)
                .syncStage("CDC").sourceTime((Long) sourceTime).eventTime(event.getReferenceTime()).nodeIds(path));
        if (pending.isEmpty()) checkpoint();
    }

    // Capture the outstanding table batches before a flush. Later calls cannot replace
    // the captured positions or make an earlier, still collecting table disappear.
    private void checkpoint() {
        if (positions.isEmpty()) return;
        List<CompletableFuture<Void>> waits = new ArrayList<>();
        waits.add(confirmed);
        uploading.values().forEach(w -> waits.add(w.done));
        pending.values().forEach(w -> waits.add(w.done));
        List<TapCallbackOffset> snapshot = new ArrayList<>(positions.values());
        positions.clear();
        confirmed = CompletableFuture.allOf(waits.toArray(new CompletableFuture<?>[0]))
                .thenRunAsync(() -> {
                    context.configContext();
                    synchronized (confirmation) {
                        for (TapCallbackOffset position : snapshot) {
                            check();
                            callback.accept(position);
                        }
                    }
                }, uploads).whenComplete((unused, error) -> {
                    if (error != null) fail(error);
                });
    }

    private synchronized void timeout(Window window) {
        if (closed || failure != null || pending.get(window.id) != window) return;
        try {
            Window previous = uploading.get(window.id);
            if (previous == null) seal(window, "timer");
            else previous.done.thenRunAsync(() -> timeout(window), worker);
        } catch (Throwable error) {
            fail(error);
        }
    }

    private void seal(Window window, String trigger) {
        Window previous = uploading.get(window.id);
        if (previous != null) awaitUpload(previous.done);
        if (!batch.disk) {
            // Bound the second (uploading) set as well. Only upload workers remove entries.
            List<Window> active = new ArrayList<>(uploading.values());
            long total = active.stream().mapToLong(w -> w.bytes).sum() + window.bytes;
            for (Window other : active) {
                if (total <= MEMORY_BYTES) break;
                awaitUpload(other.done);
                total -= other.bytes;
            }
        }
        check();
        if (window.file != null) window.file.seal();
        checkpoint();
        window.deadline.cancel(false);
        pending.remove(window.id);
        pendingBytes -= window.bytes;
        uploading.put(window.id, window);
        uploads.execute(() -> upload(window, trigger));
    }

    private void upload(Window window, String trigger) {
        try {
            context.configContext();
            check();
            DorisAsyncBatchPlanner planner = new DorisAsyncBatchPlanner();
            List<DorisBatch> requests = planner.plan(window.partsForTable, jdbc, serializer,
                    batch.keepLastSameColumnUpdate && window.updatesOnly);
            int before = window.partsForTable.size();
            int bound = planner.lowerBoundLoads;
            window.partsForTable.clear();
            if (batch.keepLastSameColumnUpdate && window.rows > 1) {
                context.getLog().info("[DorisAsyncWriter] table={} inputRows={} collapsedRows={} retainedRows={} keepLastReason={}",
                        window.id, window.rows, planner.collapsedRows, window.rows - planner.collapsedRows,
                        window.updatesOnly ? planner.keepLastReason : "mixed-events");
            }
            context.getLog().info("[DorisAsyncWriter] table={} partsBeforeCompact={} partsAfterCompact={} "
                            + "repeatedKeyRows={} unsafeRows={} unverifiedRows={} greedyLoads={} savedLoads={} "
                            + "distinctKeys={} maxEventsPerKey={} maxEventsPerKeyAndColumns={} lowerBoundLoads={}",
                    window.id, before, requests.size(), planner.repeatedKeys, planner.unsafeRows, planner.unverifiedRows,
                    requests.size() + planner.savedRequests, planner.savedRequests, planner.distinctKeys,
                    planner.maxEventsPerKey, planner.maxEventsPerKeyAndColumns, bound);
            for (DorisBatch part : requests) {
                uploadPart(window, part);
            }
            context.getLog().info("[DorisAsyncWriter] table={} rows={} loads={} tableChanges={} columnChanges={} "
                            + "capacitySplits={} elapsedMs={} trigger={} bytes={} cache={} "
                            + "actualLoads={} lowerBoundLoads={} optimizationGap={} planGap={} extraAttempts={}",
                    window.id, window.rows, window.loads, window.tableChanges, window.columnChanges,
                    window.capacitySplits, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - window.started),
                    trigger, window.bytes, batch.disk ? "disk" : "memory", window.loads, bound,
                    bound < 0 ? -1 : window.loads - bound, bound < 0 ? -1 : requests.size() - bound,
                    window.loads - requests.size());
            window.close();
            uploading.remove(window.id, window);
            window.done.complete(null);
        } catch (Throwable error) {
            window.done.completeExceptionally(error);
            fail(error);
        }
    }

    // Only split explicit pre-transaction size rejections. The engine owns retries.
    private void uploadPart(Window window, DorisBatch original) throws Exception {
        int from = 0;
        while (from < original.rows()) {
            check();
            long max = requestLimit.get();
            DorisBatch request = max == Long.MAX_VALUE ? original : original.jsonPart(from, max, serializer);
            try {
                request.finish();
                check();
                window.loads++;
                uploader.get().uploadBatch(original.schema, original.columns, request);
                from += request.rows();
            } catch (DorisRequestLimit rejected) {
                if (!(serializer instanceof JsonSerializer) || request.rows() == 1 || rejected.sent != request.getContentLength()
                        || rejected.limit <= 0 || rejected.limit >= rejected.sent) throw rejected;
                long effective = requestLimit.accumulateAndGet(rejected.limit, Math::min);
                context.getLog().info("[DorisAsyncWriter] Splitting rejected JSON request of {} bytes at {} bytes",
                        rejected.sent, effective);
            }
        }
    }

    private void fail(Throwable error) {
        if (error instanceof CompletionException && error.getCause() instanceof TapPdkRetryableEx) {
            error = error.getCause();
        }
        synchronized (confirmation) {
            if (closed || failure != null) return;
            failure = error;
        }
        // Publish failure before waiting for the admission lock: drain may be waiting for this worker.
        releaseWindows();
        if (error instanceof TapPdkRetryableEx) {
            context.getLog().warn("Doris asynchronous Stream Load failed, deferring to PDK", error);
        } else {
            context.getLog().error("Doris asynchronous Stream Load failed", error);
        }
    }

    private synchronized void releaseWindows() {
        pending.values().forEach(Window::close);
        uploading.values().forEach(Window::close);
        pending.clear();
        uploading.clear();
        positions.clear();
    }

    private void awaitUpload(CompletableFuture<Void> future) {
        while (true) {
            check();
            try {
                future.get(100, TimeUnit.MILLISECONDS);
                check();
                return;
            } catch (TimeoutException ignored) {
                // A stopped executor can discard queued tasks. Recheck cancellation and failures.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DorisRuntimeException("Doris drain interrupted", e);
            } catch (ExecutionException e) {
                throw uploadFailure("Doris did not confirm the complete flush", e.getCause());
            }
        }
    }

    public synchronized void drain() {
        try {
            check();
            checkpoint();
            for (Window window : new ArrayList<>(pending.values())) seal(window, "drain");
            for (Window window : uploading.values()) awaitUpload(window.done);
            awaitUpload(confirmed);
        } catch (RuntimeException | Error error) {
            fail(error);
            throw error;
        }
    }

    private void check() {
        if (closed || Thread.currentThread().isInterrupted()) throw new IllegalStateException("Doris write stopped");
        if (failure != null) throw uploadFailure("Previous Doris write failed", failure);
    }

    private static RuntimeException uploadFailure(String message, Throwable cause) {
        if (cause instanceof TapPdkRetryableEx) return (TapPdkRetryableEx) cause;
        // A checkpoint may observe the upload failure through CompletableFuture.allOf first.
        Throwable original = cause instanceof CompletionException ? cause.getCause() : cause;
        if (original instanceof DorisTabletVersionLimitException) return (DorisTabletVersionLimitException) original;
        return new DorisRuntimeException(message, cause);
    }

    @Override
    public void close() {
        synchronized (confirmation) {
            closed = true;
        }
        // Cancelled upload tasks may never run their completion handlers.
        releaseWindows();
        worker.shutdownNow();
        uploads.shutdownNow();
        loaders.forEach(DorisStreamLoader::shutdown);
    }
}
