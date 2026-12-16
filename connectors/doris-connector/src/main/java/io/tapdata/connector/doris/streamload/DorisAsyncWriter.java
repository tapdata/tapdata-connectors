package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.tapdata.base.ConnectorBase.writeListResult;

/**
 * One target, one ordered sequence of flushes. Admissions and sealing share a monitor.
 * A checkpoint belongs to a complete group of table loads, never to a single table.
 */
public final class DorisAsyncWriter implements AutoCloseable {
    private static final int MAX_ROWS = 10000;
    private static final long MAX_BYTES = 64L << 20;
    private static final int WAIT_MS = 500;
    private final TapConnectorContext context;
    private final Consumer<Object> callback;
    private final DorisConfig config;
    private final MessageSerializer serializer;
    private final DorisStreamLoader uploader;
    private final long tableLimit;
    private final ScheduledExecutorService worker;
    private final Map<String, Part> pending = new LinkedHashMap<>();
    private final Map<String, TapCallbackOffset> positions = new LinkedHashMap<>();
    private int rows;
    private long bytes;
    private volatile boolean closed;
    private volatile Throwable failure;
    private boolean scheduled;

    private final class Part {
        final TapTable table;
        final Set<String> columns;
        final DorisBatch batch = new DorisBatch(tableLimit, serializer);

        Part(TapTable table, Set<String> columns) {
            this.table = table;
            this.columns = new HashSet<>(columns);
            batch.write(serializer.batchStart());
        }
    }

    public DorisAsyncWriter(TapConnectorContext context, DorisJdbcContext jdbc) {
        this.context = context;
        callback = context.getFlushOffsetCallback();
        config = (DorisConfig) jdbc.getConfig();
        serializer = config.getWriteFormatEnum() == DorisConfig.WriteFormat.json ? new JsonSerializer() : new CsvSerializer();
        tableLimit = config.getWriteByteBufferCapacity() == null ? Constants.CACHE_BUFFER_SIZE
                : config.getWriteByteBufferCapacity() * 1024L;
        uploader = new DorisStreamLoader(jdbc, Boolean.TRUE.equals(config.getUseHTTPS())
                ? HttpUtil.generationHttpClient() : new HttpUtil().getHttpClient());
        worker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "doris-stream-load");
            thread.setDaemon(true);
            return thread;
        });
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
                Set<String> columns = DorisStreamLoader.getDataColumns(event);
                Part part = pending.get(table.getId());
                if (part != null && (part.table != table || (!aggregate && !part.columns.equals(columns))
                        || !part.batch.canWrite(data.length))) {
                    // Preserve same-table ordering across partial updates without
                    // forcing unrelated tables to discard their collection window.
                    upload(part);
                    pending.remove(table.getId());
                    part = null;
                }
                if (bytes + data.length > MAX_BYTES && rows > 0) {
                    drain();
                    part = null;
                }
                if (part == null) {
                    part = new Part(table, columns);
                    pending.put(table.getId(), part);
                    bytes += part.batch.getContentLength();
                }
                long before = part.batch.getContentLength();
                part.batch.addRow(data);
                bytes += part.batch.getContentLength() - before;
                rows++;
                metrics.increase(event);
                if (rows >= MAX_ROWS || bytes >= MAX_BYTES) drain();
            }
            WriteListResult<TapRecordEvent> result = writeListResult();
            metrics.writeIntoResultList(result);
            notify.accept(result);
            schedule();
            return true;
        } catch (Throwable error) {
            failure = error;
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
        positions.put(String.valueOf(path.get(0)), new TapCallbackOffset().streamOffset(offset)
                .syncStage("CDC").sourceTime((Long) sourceTime).eventTime(event.getReferenceTime()).nodeIds(path));
        schedule();
    }

    private void schedule() {
        if (scheduled || (pending.isEmpty() && positions.isEmpty())) return;
        scheduled = true;
        worker.schedule(() -> {
            try {
                context.configContext();
                synchronized (this) {
                    scheduled = false;
                    if (!closed && failure == null) drain();
                }
            } catch (Throwable error) {
                failure = error;
                if (!closed) context.getLog().error("Doris asynchronous Stream Load failed", error);
            }
        }, WAIT_MS, TimeUnit.MILLISECONDS);
    }

    private void upload(Part part) throws Exception {
        check();
        long size = part.batch.getContentLength();
        uploader.uploadBatch(part.table, part.columns, part.batch);
        bytes -= size;
        rows -= part.batch.rows();
    }

    public synchronized void drain() {
        check();
        try {
            for (Part part : pending.values()) upload(part);
            pending.clear();
            for (TapCallbackOffset position : positions.values()) {
                check();
                callback.accept(position);
            }
            positions.clear();
        } catch (Throwable error) {
            failure = error;
            throw new DorisRuntimeException("Doris did not confirm the complete flush", error);
        }
    }

    private void check() {
        if (closed || Thread.currentThread().isInterrupted()) throw new IllegalStateException("Doris write stopped");
        if (failure != null) throw new DorisRuntimeException("Previous Doris write failed", failure);
    }

    @Override
    public void close() {
        // Cancel the active HTTP request before waiting for the admission lock.
        // Unconfirmed data is replayed from the last engine checkpoint.
        closed = true;
        worker.shutdownNow();
        uploader.shutdown();
        synchronized (this) {
            pending.clear();
            positions.clear();
        }
    }
}
