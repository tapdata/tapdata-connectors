package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static io.tapdata.base.ConnectorBase.writeListResult;

/**
 * One collecting window and at most one uploading window per target. No PUT on the caller.
 * A checkpoint belongs to a complete group of table loads, never to a single table.
 */
public final class DorisAsyncWriter implements AutoCloseable {
    private static final int VERSION_RETRIES = 5;
    private static final SecureRandom RETRY_JITTER = new SecureRandom();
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
    private final long tableLimit;
    private final AtomicLong requestLimit = new AtomicLong(Long.MAX_VALUE);
    private final ScheduledExecutorService worker;
    private Window pending = new Window();
    private DorisWindowFile uploadingFile;
    private ScheduledFuture<?> deadline;
    private CompletableFuture<Void> inFlight = CompletableFuture.completedFuture(null);
    private volatile boolean closed;
    private volatile Throwable failure;

    private final class Window {
        final Map<String, List<DorisBatch>> tables = new LinkedHashMap<>();
        final Map<String, TapCallbackOffset> positions = new LinkedHashMap<>();
        DorisWindowFile file;
        long bytes;
        int rows;
        final AtomicInteger loads = new AtomicInteger();
        int tableChanges;
        int columnChanges;
        int capacitySplits;

        DorisWindowFile.Part diskPart() {
            if (!batch.disk) return null;
            if (file == null) file = new DorisWindowFile();
            return file.new Part(serializer);
        }

        void add(TapTable table, TapRecordEvent event, boolean aggregate, byte[] data) {
            Set<String> columns = DorisStreamLoader.getDataColumns(event);
            List<DorisBatch> partsForTable = tables.computeIfAbsent(table.getId(), key -> new ArrayList<>());
            DorisBatch part = partsForTable.isEmpty() ? null : partsForTable.get(partsForTable.size() - 1);
            if (part != null) {
                // Count all matching predicates. One boundary can have more than one cause.
                boolean tableChanged = part.table != table;
                boolean columnsChanged = !aggregate && !part.columns.equals(columns);
                boolean full = !part.canWrite(data.length);
                if (tableChanged) tableChanges++;
                if (columnsChanged) columnChanges++;
                if (full) capacitySplits++;
                if (tableChanged || columnsChanged || full) part = null;
            }
            if (part == null) {
                part = new DorisBatch(tableLimit, serializer, diskPart(), table, columns,
                        DorisTableType.Unique.name().equals(config.getUniqueKeyType(table.getId())));
                part.write(serializer.batchStart());
                partsForTable.add(part);
                bytes += part.getContentLength();
            }
            long before = part.getContentLength();
            part.add(event, data);
            bytes += part.getContentLength() - before;
            rows++;
        }
    }

    public DorisAsyncWriter(TapConnectorContext context, DorisJdbcContext jdbc) {
        batch = new DorisBatchOptions(context.getNodeConfig());
        this.context = context;
        this.jdbc = jdbc;
        callback = context.getFlushOffsetCallback();
        config = (DorisConfig) jdbc.getConfig();
        serializer = config.getWriteFormatEnum() == DorisConfig.WriteFormat.json ? new JsonSerializer() : new CsvSerializer();
        tableLimit = config.getWriteByteBufferCapacity() == null ? Constants.CACHE_BUFFER_SIZE
                : config.getWriteByteBufferCapacity() * 1024L;
        // DorisStreamLoader holds request-local mutable state, so never share it across workers.
        uploader = ThreadLocal.withInitial(() -> {
            DorisStreamLoader loader = new DorisStreamLoader(jdbc, Boolean.TRUE.equals(config.getUseHTTPS())
                    ? HttpUtil.generationHttpClient() : new HttpUtil().getHttpClient());
            loaders.add(loader);
            if (closed) loader.shutdown();
            return loader;
        });
        // The pool worker owns its loader across windows. Only that thread can clear its binding.
        uploads = Executors.newFixedThreadPool(batch.uploadConcurrency, workerTask -> daemon(() -> {
            try {
                workerTask.run();
            } finally {
                uploader.remove();
            }
        }, "doris-stream-load"));
        worker = Executors.newSingleThreadScheduledExecutor(r -> daemon(r, "doris-window-timer"));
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
        boolean aggregate = DorisTableType.Aggregate.name().equals(config.getUniqueKeyType(table.getId()));
        DorisStreamLoader.Metrics metrics = new DorisStreamLoader.Metrics();
        try {
            for (TapRecordEvent event : records) {
                check();
                byte[] data = serializer.serialize(table, event, aggregate);
                if (pending.bytes + data.length > batch.maxBytes && pending.rows > 0) seal("bytes");
                pending.add(table, event, aggregate, data);
                metrics.increase(event);
                if (pending.rows >= batch.maxRows) seal("rows");
                else if (pending.bytes >= batch.maxBytes) seal("bytes");
            }
            WriteListResult<TapRecordEvent> result = writeListResult();
            metrics.writeIntoResultList(result);
            notify.accept(result);
            schedule();
            return true;
        } catch (Throwable error) {
            fail(error);
            throw error;
        }
    }

    // A per-table DML position can overtake an earlier table or partition that
    // hasn't reached writeRecord yet. Only engine control positions cover intake.
    public synchronized void control(HeartbeatEvent event) {
        check();
        Object offset = event.getInfo("streamOffset");
        Object sourceTime = event.getInfo("sourceTime");
        Object ids = event.getInfo("nodeIds");
        if (offset == null || !(sourceTime instanceof Long) || !(ids instanceof List)
                || ((List<?>) ids).isEmpty() || !"CDC".equals(String.valueOf(event.getInfo("syncStage")))) return;
        List<?> path = new ArrayList<>((List<?>) ids);
        pending.positions.put(String.valueOf(path.get(0)), new TapCallbackOffset().streamOffset(offset)
                .syncStage("CDC").sourceTime((Long) sourceTime).eventTime(event.getReferenceTime()).nodeIds(path));
        schedule();
    }

    private void schedule() {
        if (deadline != null || (pending.rows == 0 && pending.positions.isEmpty())) return;
        Window window = pending;
        deadline = worker.schedule(() -> flushIfCurrent(window), batch.flushIntervalMs, TimeUnit.MILLISECONDS);
    }

    private synchronized void flushIfCurrent(Window window) {
        if (pending != window || closed || failure != null) return;
        try {
            // Keep accepting during a slow upload. Only hard limits and explicit drains block.
            if (inFlight.isDone()) {
                seal("timer");
            } else {
                inFlight.thenRunAsync(() -> flushIfCurrent(window), worker);
            }
        } catch (Throwable error) {
            fail(error);
        }
    }

    // Caller holds the admission monitor. Only one window can submit work, at most batch.maxRows
    // parts. A table belongs to exactly one worker until all of its parts have completed.
    private void seal(String trigger) {
        awaitUpload();
        if (pending.rows == 0 && pending.positions.isEmpty()) return;
        if (deadline != null) deadline.cancel(false);
        deadline = null;
        Window window = pending;
        if (window.file != null) window.file.seal();
        uploadingFile = window.file;
        pending = new Window();
        long started = System.nanoTime();
        List<CompletableFuture<Void>> tasks = new ArrayList<>();
        for (List<DorisBatch> parts : window.tables.values()) {
            tasks.add(CompletableFuture.runAsync(() -> upload(window, parts), uploads));
        }
        inFlight = CompletableFuture.allOf(tasks.toArray(new CompletableFuture<?>[0]))
                .thenRunAsync(() -> {
                    context.configContext();
                    synchronized (confirmation) {
                        check();
                        for (TapCallbackOffset position : window.positions.values()) {
                            check();
                            callback.accept(position);
                        }
                    }
                    if (window.rows > 0) {
                        TapLogger.info("DorisAsyncWriter", "rows={} tables={} loads={} tableChanges={} "
                                        + "columnChanges={} capacitySplits={} confirmed={} elapsedMs={} trigger={} bytes={} cache={}",
                                window.rows, window.tables.size(), window.loads.get(), window.tableChanges,
                                window.columnChanges, window.capacitySplits, window.positions.size(),
                                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), trigger, window.bytes, batch.disk ? "disk" : "memory");
                    }
                }, uploads).whenComplete((unused, error) -> {
                    if (window.file != null) window.file.close();
                    if (error != null) fail(error);
                });
    }

    private void upload(Window window, List<DorisBatch> parts) {
        try {
            context.configContext();
            check();
            for (DorisBatch part : DorisBatch.compact(parts, jdbc)) {
                uploadPart(window, part);
            }
        } catch (Throwable error) {
            fail(error);
            throw new DorisRuntimeException("Doris table upload failed", error);
        }
    }

    // Each successful prefix is sent once. Never retry timeouts or ambiguous responses here.
    private void uploadPart(Window window, DorisBatch original) throws Exception {
        int from = 0;
        while (from < original.rows()) {
            check();
            long max = requestLimit.get();
            DorisBatch request = max == Long.MAX_VALUE ? original : original.jsonPart(from, max, serializer);
            try {
                sendWithRetry(window, original, request);
                from += request.rows();
            } catch (DorisRequestLimit rejected) {
                if (!(serializer instanceof JsonSerializer) || request.rows() == 1 || rejected.sent != request.getContentLength()
                        || rejected.limit <= 0 || rejected.limit >= rejected.sent) throw rejected;
                long effective = requestLimit.accumulateAndGet(rejected.limit, Math::min);
                TapLogger.info("DorisAsyncWriter", "Splitting rejected JSON request of {} bytes at {} bytes",
                        rejected.sent, effective);
            }
        }
    }

    // Keep the exact slice on its table worker. Only an explicit version rejection can be replayed.
    private void sendWithRetry(Window window, DorisBatch part, DorisBatch request) throws Exception {
        request.finish();
        for (int attempt = 0; ; attempt++) {
            check();
            window.loads.incrementAndGet();
            try {
                uploader.get().uploadBatch(part.table, part.columns, request);
                return;
            } catch (DorisVersionLimit rejected) {
                if (attempt >= VERSION_RETRIES) throw rejected;
                int base = 1000 << attempt;
                int delay = base + RETRY_JITTER.nextInt(base / 4);
                TapLogger.warn("DorisAsyncWriter", "Table {} E-235 retry {}/{} in {} ms: {}",
                        part.table.getId(), attempt + 1, VERSION_RETRIES, delay, rejected.getMessage());
                TimeUnit.MILLISECONDS.sleep(delay);
            }
        }
    }

    private void fail(Throwable error) {
        synchronized (confirmation) {
            if (closed || failure != null) return;
            failure = error;
        }
        // Publish failure before waiting for the admission lock: drain may be waiting for this worker.
        releaseWindows();
        context.getLog().error("Doris asynchronous Stream Load failed", error);
    }

    private synchronized void releaseWindows() {
        if (deadline != null) deadline.cancel(false);
        if (pending.file != null) pending.file.close();
        if (uploadingFile != null) uploadingFile.close();
        pending = new Window();
        uploadingFile = null;
    }

    private void awaitUpload() {
        while (true) {
            check();
            try {
                inFlight.get(100, TimeUnit.MILLISECONDS);
                check();
                return;
            } catch (TimeoutException ignored) {
                // A stopped executor can discard queued tasks. Recheck cancellation and failures.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DorisRuntimeException("Doris drain interrupted", e);
            } catch (ExecutionException e) {
                throw new DorisRuntimeException("Doris did not confirm the complete flush", e.getCause());
            }
        }
    }

    public synchronized void drain() {
        try {
            seal("drain");
            awaitUpload();
        } catch (RuntimeException | Error error) {
            fail(error);
            throw error;
        }
    }

    private void check() {
        if (closed || Thread.currentThread().isInterrupted()) throw new IllegalStateException("Doris write stopped");
        if (failure != null) throw new DorisRuntimeException("Previous Doris write failed", failure);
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
