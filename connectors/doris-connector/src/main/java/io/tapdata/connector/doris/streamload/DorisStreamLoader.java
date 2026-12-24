package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.connector.doris.DorisExceptionCollector;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.connector.doris.streamload.exception.StreamLoadException;
import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.apache.http.client.HttpResponseException;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;

import java.io.IOException;
import java.net.URLEncoder;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static io.tapdata.base.ConnectorBase.writeListResult;

/**
 * @author jarad
 * @date 7/14/22
 */
public class DorisStreamLoader {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String HTTPS_LOAD_URL_PATTERN = "https://%s/api/%s/%s/_stream_load";
    private static final String HTTP_LOAD_URL_PATTERN = "http://%s/api/%s/%s/_stream_load";
    private static final String LABEL_PREFIX_PATTERN = "tapdata_%s_%s";

    private final Log log;
    private final DorisConfig dorisConfig;
    private final CloseableHttpClient httpClient;
    private DorisBatch recordStream;
    private final DorisBatchPlanner planner;
    private final DorisWriteStats stats;
    private final DorisWriteCoordinator coordinator;
    private DorisWriteStats.Call call = new DorisWriteStats.Call();

    private volatile boolean closed;
    private final AtomicInteger lastEventFlag;
    private final AtomicReference<Set<String>> dataColumns;
    private MessageSerializer messageSerializer;
    private final Metrics metrics;

    public DorisStreamLoader(DorisJdbcContext dorisJdbcContext, CloseableHttpClient httpClient, Log log) {
        this(dorisJdbcContext, httpClient, log, new DorisWriteStats(), new DorisWriteCoordinator());
    }

    public DorisStreamLoader(DorisJdbcContext dorisJdbcContext, CloseableHttpClient httpClient, Log log,
                             DorisWriteStats stats, DorisWriteCoordinator coordinator) {
        this.log = log;
        this.coordinator = coordinator;
        this.stats = stats;
        this.planner = new DorisBatchPlanner(dorisJdbcContext);
        this.dorisConfig = (DorisConfig) dorisJdbcContext.getConfig();
        this.httpClient = httpClient;
        Integer writeByteBufferCapacity = dorisConfig.getWriteByteBufferCapacity();
        long limit = writeByteBufferCapacity == null ? Constants.CACHE_BUFFER_SIZE : writeByteBufferCapacity * 1024L;
        this.lastEventFlag = new AtomicInteger(0);
        this.dataColumns = new AtomicReference<>();
        initMessageSerializer();
        this.recordStream = new DorisBatch(limit, messageSerializer);
        this.metrics = new Metrics();
    }

    private void initMessageSerializer() {
        DorisConfig.WriteFormat writeFormat = dorisConfig.getWriteFormatEnum();
        log.info("[DorisStreamLoader] Doris stream load run with {} format", writeFormat);
        switch (writeFormat) {
            case csv:
                messageSerializer = new CsvSerializer();
                break;
            case json:
                messageSerializer = new JsonSerializer();
                break;
        }
    }

    public void writeRecord(final List<TapRecordEvent> tapRecordEvents, final TapTable table, Consumer<WriteListResult<TapRecordEvent>> writeListResultConsumer) throws Throwable {
        call = new DorisWriteStats.Call();
        boolean success = false;
        try {
            checkRunning();
            log.debug("[DorisStreamLoader] Batch events length is: {}", tapRecordEvents.size());
            WriteListResult<TapRecordEvent> listResult = writeListResult();
            boolean isAgg = DorisTableType.Aggregate.toString().equals(dorisConfig.getUniqueKeyType(table.getId()));
            for (TapRecordEvent tapRecordEvent : planner.plan(tapRecordEvents, table, call)) {
                checkRunning();
                byte[] bytes = messageSerializer.serialize(table, tapRecordEvent, isAgg);
                Set<String> columns = getDataColumns(tapRecordEvent, table);
                if (needFlush(columns, bytes.length, isAgg)) {
                    flush(table, listResult);
                }
                if (lastEventFlag.get() == 0) {
                    startLoad(tapRecordEvent, columns);
                }
                writeRecord(bytes);
                metrics.increase(tapRecordEvent);
            }
            Long key = tapRecordEvents.size() == 1 && messageSerializer instanceof JsonSerializer
                    && DorisTableType.Unique.name().equals(dorisConfig.getUniqueKeyType(table.getId()))
                    ? DorisBatchPlanner.singleKey(table, tapRecordEvents.get(0)) : null;
            flush(table, listResult, key);
            checkRunning();
            writeListResultConsumer.accept(listResult);
            success = true;
        } finally {
            resetBatch();
            stats.record(tapRecordEvents.size(), call, success, log);
        }
    }

    private void resetBatch() {
        lastEventFlag.set(0);
        dataColumns.set(null);
        recordStream.clear();
        metrics.clear();
    }

    public void writeRecord(byte[] record) throws IOException {
        recordStream.addRow(record);
    }

    public void startLoad(final TapRecordEvent recordEvent) throws IOException {
        startLoad(recordEvent, eventColumns(recordEvent));
    }

    private void startLoad(TapRecordEvent recordEvent, Set<String> columns) {
        recordStream.write(messageSerializer.batchStart());
        lastEventFlag.set(OperationType.getOperationFlag(recordEvent));
        dataColumns.set(columns);
    }

    // Match the serializers: an explicit null is a write, an absent or unmapped field is not.
    static Set<String> getDataColumns(TapRecordEvent recordEvent, TapTable table) {
        Set<String> fields = eventColumns(recordEvent);
        Set<String> target = table.getNameFieldMap().keySet();
        if (target.containsAll(fields)) return fields;
        Set<String> projected = new HashSet<>(fields);
        projected.retainAll(target);
        return projected;
    }

    private static Set<String> eventColumns(TapRecordEvent recordEvent) {
        if (recordEvent instanceof TapInsertRecordEvent) {
            return ((TapInsertRecordEvent) recordEvent).getAfter().keySet();
        } else if (recordEvent instanceof TapUpdateRecordEvent) {
            return ((TapUpdateRecordEvent) recordEvent).getAfter().keySet();
        } else if (recordEvent instanceof TapDeleteRecordEvent) {
            return ((TapDeleteRecordEvent) recordEvent).getBefore().keySet();
        }
        return Collections.emptySet();
    }

    public RespContent put(final TapTable table) throws StreamLoadException, DorisRetryableException {
        return put(new DorisWriteSchema(table, dorisConfig), dataColumns.get());
    }

    private RespContent put(DorisWriteSchema schema, Set<String> columns) throws StreamLoadException, DorisRetryableException {
        DorisConfig.WriteFormat writeFormat = dorisConfig.getWriteFormatEnum();
        StreamLoadDiagnostics diagnostics = new StreamLoadDiagnostics();
        String label = null;
        try {
            final String loadUrl = buildLoadUrl(dorisConfig.getDorisHttp(), dorisConfig.getDatabase(), schema.tableId);
            diagnostics.initialEndpoint = StreamLoadDiagnostics.endpoint(loadUrl);
            diagnostics.batchBytes = recordStream.getContentLength();
            final String prefix = buildPrefix(URLEncoder.encode(schema.tableId).replace("%", ""));

            label = prefix + "-" + UUID.randomUUID();
            HttpPutBuilder putBuilder = new HttpPutBuilder();
            org.apache.http.HttpEntity entity = recordStream.disk == null
                    ? new ReplayableStreamLoadEntity(recordStream, diagnostics)
                    : recordStream.disk.request(diagnostics);
            putBuilder.setUrl(loadUrl)
                    // 前端表单传出来的值和tdd json加载的值可能有差别，如前端传的pwd可能是null，tdd的是空字符串
                    .baseAuth(dorisConfig.getUser(), dorisConfig.getPassword())
                    .addCommonHeader()
                    .addFormat(writeFormat)
                    .addColumns(schema.loadColumns(columns))
                    .setLabel(label)
                    .setEntity(entity);
            if (schema.partialUpdate()) {
                putBuilder.enableDelete().addPartialHeader();
            } else {
                putBuilder.enableAppend();
            }
            HttpPut httpPut = putBuilder.build();
            HttpClientContext context = HttpClientContext.create();
            context.setAttribute(StreamLoadDiagnostics.KEY, diagnostics);
            log.debug("[DorisStreamLoader] Stream load start: label={}, endpoint={}, bytes={}, repeatable=true",
                    label, StreamLoadDiagnostics.endpoint(loadUrl), entity.getContentLength());
            diagnostics.phase = "execute";
            call.loads++;
            long started = System.nanoTime();
            try (CloseableHttpResponse execute = httpClient.execute(httpPut, context)) {
                diagnostics.phase = "validate_load_response";
                RespContent result = handlePreCommitResponse(execute);
                if (diagnostics.bodyWrites > 1) {
                    log.warn("[DorisStreamLoader] Stream load recovered after body replay: label={}, {}", label, diagnostics);
                } else {
                    log.debug("[DorisStreamLoader] Stream load completed: label={}, {}", label, diagnostics);
                }
                return result;
            } finally {
                call.loadNanos += System.nanoTime() - started;
            }
        } catch (DorisTabletVersionLimitException | DorisRetryableException e) {
            log.warn("[DorisStreamLoader] Stream load failed: label={}, failure={}, {}", label, diagnostics.failureSummary(e), diagnostics);
            throw e;
        } catch (Exception e) {
            String failure = diagnostics.failureSummary(e);
            log.warn("[DorisStreamLoader] Stream load failed: label={}, failure={}, {}", label, failure, diagnostics);
            throw new StreamLoadException("Call stream load error: label=" + label + ", " + failure + ", " + diagnostics, e);
        }
    }

    public RespContent handlePreCommitResponse(CloseableHttpResponse response) throws Exception {
        return validateImport(response, recordStream.rows());
    }

    static RespContent validateImport(CloseableHttpResponse response, int rows) throws Exception {
        final int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200 || response.getEntity() == null) {
            throw new DorisRetryableException("Stream load error: " + response.getStatusLine(),
                    new HttpResponseException(statusCode, response.getStatusLine().getReasonPhrase()));
        }
        String loadResult = EntityUtils.toString(response.getEntity());
        JsonNode body = OBJECT_MAPPER.readTree(loadResult);
        if (body == null || !body.isObject()) throw new StreamLoadException("Missing Stream Load result");
        RespContent result = OBJECT_MAPPER.treeToValue(body, RespContent.class);
        // The transaction is committed. Only visibility is delayed.
        if ("Publish Timeout".equals(result.getStatus())) return result;
        if (!result.isSuccess()) {
            if ("Fail".equals(result.getStatus())) {
                if (result.getMessage() != null && result.getMessage().contains("[E-235]")) {
                    throw new DorisTabletVersionLimitException(loadResult);
                }
                if (matches(body, "TxnId", -1) && matches(body, "NumberTotalRows", 0)
                        && matches(body, "NumberLoadedRows", 0)) {
                    DorisRequestLimit.check(result.getMessage());
                }
            }
            String message = String.valueOf(result.getMessage()).toLowerCase(Locale.ROOT);
            if (result.getStatus() == null
                    || message.contains("too many filtered rows") || message.contains("access denied")) {
                throw new StreamLoadException("Stream load not confirmed: " + loadResult);
            }
            throw new DorisRetryableException(loadResult);
        }
        if (!matches(body, "NumberTotalRows", rows) || !matches(body, "NumberLoadedRows", rows)
                || !matches(body, "NumberFilteredRows", 0) || !matches(body, "NumberUnselectedRows", 0)) {
            throw new StreamLoadException("Doris did not confirm all " + rows + " rows: " + loadResult);
        }
        return result;
    }

    private static boolean matches(JsonNode body, String field, long expected) {
        JsonNode value = body.path(field);
        return value.isIntegralNumber() && value.canConvertToLong() && value.longValue() == expected;
    }

    public RespContent flush(TapTable table) throws DorisRetryableException {
        return flush(table, null);
    }

    public RespContent flush(TapTable table, WriteListResult<TapRecordEvent> listResult) throws DorisRetryableException {
        return flush(table, listResult, null);
    }

    private RespContent flush(TapTable table, WriteListResult<TapRecordEvent> listResult, Long key) throws DorisRetryableException {
        // the stream is not started yet, no response to get
        if (lastEventFlag.get() == 0) {
            return null;
        }
        try {
            checkRunning();
            RespContent respContent = key != null
                    ? coordinator.send(table, dataColumns.get(), key, recordStream, () -> upload(table))
                    : upload(table);
            checkRunning();
            log.info("[DorisStreamLoader] Execute stream load response: status={}", respContent.getStatus());
            if (null != listResult) {
                metrics.writeIntoResultList(listResult);
            }
            return respContent;
        } catch (DorisTabletVersionLimitException | DorisRetryableException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DorisRuntimeException(e);
        } catch (Exception e) {
            throw new DorisRuntimeException(e);
        } finally {
            resetBatch();
        }
    }

    private RespContent upload(TapTable table) throws Exception {
        checkRunning();
        recordStream.finish();
        return put(table);
    }

    private void checkRunning() throws InterruptedException {
        if (closed) throw new IllegalStateException("Doris loader stopped");
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Doris write interrupted");
    }

    public void shutdown() {
        closed = true;
        try {
            this.httpClient.close();
        } catch (Exception ignored) {
            // Closing the HTTP client is best-effort during loader shutdown.
        }
    }

    protected String buildLoadUrl(final String dorisHttp, final String database, final String tableName) {
        if (Boolean.TRUE.equals(dorisConfig.getUseHTTPS()))
            return String.format(HTTPS_LOAD_URL_PATTERN, dorisHttp, database, tableName);
        else
            return String.format(HTTP_LOAD_URL_PATTERN, dorisHttp, database, tableName);
    }

    private String buildPrefix(final String tableName) {
        return String.format(LABEL_PREFIX_PATTERN, Thread.currentThread().getId(), tableName);
    }

    protected boolean needFlush(Set<String> columns, int length, boolean noNeed) {
        int lastEventType = lastEventFlag.get();
        if (lastEventType > 0 && !noNeed && !columns.equals(dataColumns.get())) return true;
        if (recordStream.canWrite(length)) return false;
        call.capacitySplits++;
        return true;
    }



    public enum OperationType {
        INSERT(1, "insert"),
        UPDATE(2, "update"),
        DELETE(3, "delete");

        private final int code;
        private final String desc;

        OperationType(int code, String desc) {
            this.code = code;
            this.desc = desc;
        }

        static int getOperationFlag(TapRecordEvent recordEvent) {
            if (recordEvent instanceof TapInsertRecordEvent) {
                return INSERT.code;
            } else if (recordEvent instanceof TapUpdateRecordEvent) {
                return UPDATE.code;
            } else if (recordEvent instanceof TapDeleteRecordEvent) {
                return DELETE.code;
            } else {
                throw new UnsupportedOperationException();
            }
        }
    }

    // Ownership of a sealed batch is transferred to this worker for a single PUT.
    void uploadBatch(DorisWriteSchema schema, Set<String> columns, DorisBatch batch) throws Exception {
        DorisBatch original = recordStream;
        try {
            this.recordStream = batch;
            checkRunning();
            put(schema, columns);
        } catch (StreamLoadException | DorisRetryableException e) {
            if (DorisExceptionCollector.isTransientStreamLoadFailure(e)) throw new TapPdkRetryableEx("doris", e);
            throw e;
        } finally {
            recordStream = original;
        }
    }

    static class Metrics {
        private long insert = 0L;
        private long update = 0L;
        private long delete = 0L;



        public void increase(TapRecordEvent tapRecordEvent) {
            if (tapRecordEvent instanceof TapInsertRecordEvent) {
                insert++;
            } else if (tapRecordEvent instanceof TapUpdateRecordEvent) {
                update++;
            } else if (tapRecordEvent instanceof TapDeleteRecordEvent) {
                delete++;
            }
        }

        public void clear() {
            insert = 0L;
            update = 0L;
            delete = 0L;
        }

        public void writeIntoResultList(WriteListResult<TapRecordEvent> listResult) {
            listResult.incrementInserted(insert);
            listResult.incrementModified(update);
            listResult.incrementRemove(delete);
        }
    }
}
