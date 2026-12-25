package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.connector.doris.DorisExceptionCollector;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.DorisRpcException;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.connector.doris.streamload.exception.DorisStreamLoadHttpException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.connector.doris.streamload.exception.StreamLoadException;
import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.apache.http.client.HttpResponseException;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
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
    private final DorisJdbcContext jdbc;
    private final long bufferLimit;
    private final DorisWriteStats stats;
    private final DorisWriteCoordinator coordinator;
    private DorisWriteStats.Call call = new DorisWriteStats.Call();

    private volatile boolean closed;
    private DorisBufferedWriter buffer;
    private final MessageSerializer messageSerializer;

    public DorisStreamLoader(DorisJdbcContext dorisJdbcContext, CloseableHttpClient httpClient, Log log) {
        this(dorisJdbcContext, httpClient, log, new DorisWriteStats(), new DorisWriteCoordinator());
    }

    public DorisStreamLoader(DorisJdbcContext dorisJdbcContext, CloseableHttpClient httpClient, Log log,
                             DorisWriteStats stats, DorisWriteCoordinator coordinator) {
        this.log = log;
        this.coordinator = coordinator;
        this.stats = stats;
        this.jdbc = dorisJdbcContext;
        this.dorisConfig = (DorisConfig) dorisJdbcContext.getConfig();
        this.httpClient = httpClient;
        Integer writeByteBufferCapacity = dorisConfig.getWriteByteBufferCapacity();
        bufferLimit = writeByteBufferCapacity == null ? Constants.CACHE_BUFFER_SIZE : writeByteBufferCapacity * 1024L;
        log.info("[DorisStreamLoader] Doris stream load run with {} format", dorisConfig.getWriteFormatEnum());
        messageSerializer = dorisConfig.getWriteFormatEnum() == DorisConfig.WriteFormat.json
                ? new JsonSerializer() : new CsvSerializer();
    }

    public void enableBuffer(TapConnectorContext context) {
        buffer = new DorisBufferedWriter(context, jdbc, this, coordinator);
    }

    public void drain() {
        if (buffer != null) buffer.drain();
    }

    public void writeRecord(List<TapRecordEvent> events, TapTable table,
                            Consumer<WriteListResult<TapRecordEvent>> consumer) throws Throwable {
        if (buffer != null) {
            buffer.writeRecord(events, table, consumer);
            return;
        }
        call = new DorisWriteStats.Call();
        boolean success = false;
        try {
            checkRunning();
            Metrics metrics = new Metrics();
            if (!events.isEmpty()) {
                DorisWriteSchema schema = new DorisWriteSchema(table, dorisConfig);
                writeBatches(events, table, schema, metrics);
            }
            checkRunning();
            WriteListResult<TapRecordEvent> result = writeListResult();
            metrics.writeIntoResultList(result);
            consumer.accept(result);
            success = true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        } finally {
            stats.record(events.size(), call, success, log);
        }
    }

    private void writeBatches(List<TapRecordEvent> events, TapTable table, DorisWriteSchema schema,
                              Metrics metrics) throws Throwable {
        boolean json = messageSerializer instanceof JsonSerializer;
        long limit = json ? coordinator.requestLimit(bufferLimit) : bufferLimit;
        Long key = events.size() == 1 && json && schema.partialUpdate()
                ? DorisBatchPlanner.singleKey(table, events.get(0)) : null;
        boolean keepLast = dorisConfig.isKeepLastSameColumnUpdate();
        List<DorisBatch> parts = new ArrayList<>();
        DorisBatch current = null;
        long buffered = 0;
        for (TapRecordEvent event : events) {
            checkRunning();
            byte[] row = messageSerializer.serialize(table, event, schema.aggregate());
            Set<String> columns = getDataColumns(event, table);
            // Bound retained bytes even when every successive row changes columns.
            if (current != null && (buffered + row.length > limit || !current.canWrite(row.length))) {
                call.capacitySplits++;
                keepLast = false;
                send(table, parts, null, false);
                parts.clear();
                current = null;
                buffered = 0;
            }
            if (current != null && !schema.aggregate() && !current.columns.equals(columns)) {
                call.switches++;
                current = null;
            }
            if (current == null) {
                current = new DorisBatch(limit, messageSerializer, schema, columns);
                current.write(messageSerializer.batchStart());
                parts.add(current);
                buffered += current.getContentLength();
            }
            keepLast &= event instanceof TapUpdateRecordEvent;
            long before = current.getContentLength();
            current.add(event, row);
            buffered += current.getContentLength() - before;
            metrics.increase(event);
        }
        send(table, parts, key, keepLast);
    }

    private void send(TapTable table, List<DorisBatch> parts, Long key, boolean keepLast) throws Exception {
        DorisBatchPlanner planner = new DorisBatchPlanner();
        List<DorisBatch> requests = planner.plan(parts, jdbc, messageSerializer, keepLast);
        if (parts.size() > 1) {
            Set<Set<String>> seen = new HashSet<>();
            Set<Set<String>> repeated = new HashSet<>();
            for (DorisBatch part : parts) {
                if (!seen.add(part.columns)) repeated.add(part.columns);
            }
            call.repeatedGroups += repeated.size();
        }
        call.grouped |= requests.size() < parts.size() || planner.collapsedRows > 0;
        if (parts.size() > 1 || planner.repeatedKeys > 0) {
            log.debug("[DorisStreamLoader] table={} parts={} loads={} repeatedKeys={} collapsedRows={} keepLastReason={} "
                            + "unsafeRows={} unverifiedRows={} distinctKeys={} maxEventsPerKey={} "
                            + "maxEventsPerKeyAndColumns={} lowerBoundLoads={} savedLoads={}",
                    table.getId(), parts.size(), requests.size(), planner.repeatedKeys, planner.collapsedRows,
                    planner.keepLastReason, planner.unsafeRows, planner.unverifiedRows, planner.distinctKeys,
                    planner.maxEventsPerKey, planner.maxEventsPerKeyAndColumns, planner.lowerBoundLoads, planner.savedRequests);
        }
        for (DorisBatch request : requests) {
            checkRunning();
            if (key == null) {
                upload(request);
            } else {
                // Only overlapping callers can share a PUT. All wait for its response.
                coordinator.send(table, request.columns, key, request, () -> upload(request));
            }
        }
    }

    RespContent upload(DorisBatch request) throws Exception {
        checkRunning();
        request.finish();
        try {
            return put(request);
        } catch (DorisRequestLimit rejected) {
            // Never resubmit here. Apply a verified pre-transaction size limit on the next engine call.
            if (messageSerializer instanceof JsonSerializer) coordinator.rejected(rejected, request.getContentLength());
            throw rejected;
        } catch (StreamLoadException | DorisRetryableException e) {
            if (DorisExceptionCollector.isTransientStreamLoadFailure(e)) throw new TapPdkRetryableEx("doris", e);
            throw e;
        }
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

    RespContent put(DorisBatch request) throws StreamLoadException, DorisRetryableException {
        DorisWriteSchema schema = request.schema;
        DorisConfig.WriteFormat writeFormat = dorisConfig.getWriteFormatEnum();
        StreamLoadDiagnostics diagnostics = new StreamLoadDiagnostics();
        String label = null;
        try {
            final String loadUrl = buildLoadUrl(dorisConfig.getDorisHttp(), dorisConfig.getDatabase(), schema.tableId);
            diagnostics.initialEndpoint = StreamLoadDiagnostics.endpoint(loadUrl);
            diagnostics.batchBytes = request.getContentLength();
            final String prefix = buildPrefix(URLEncoder.encode(schema.tableId).replace("%", ""));

            label = prefix + "-" + UUID.randomUUID();
            HttpPutBuilder putBuilder = new HttpPutBuilder();
            org.apache.http.HttpEntity entity = request.disk == null
                    ? new ReplayableStreamLoadEntity(request, diagnostics) : request.disk.request(diagnostics);
            putBuilder.setUrl(loadUrl)
                    // 前端表单传出来的值和tdd json加载的值可能有差别，如前端传的pwd可能是null，tdd的是空字符串
                    .baseAuth(dorisConfig.getUser(), dorisConfig.getPassword())
                    .addCommonHeader()
                    .addFormat(writeFormat)
                    .addColumns(schema.loadColumns(request.columns))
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
            if (buffer == null) call.loads++;
            long started = System.nanoTime();
            try (CloseableHttpResponse execute = httpClient.execute(httpPut, context)) {
                diagnostics.phase = "validate_load_response";
                RespContent result = validateImport(execute, request.rows());
                if (diagnostics.bodyWrites > 1) {
                    log.warn("[DorisStreamLoader] Stream load recovered after body replay: label={}, {}", label, diagnostics);
                } else {
                    log.debug("[DorisStreamLoader] Stream load completed: label={}, {}", label, diagnostics);
                }
                return result;
            } finally {
                if (buffer == null) call.loadNanos += System.nanoTime() - started;
            }
        } catch (DorisTabletVersionLimitException | DorisRetryableException | TapCodeException | StreamLoadException e) {
            log.warn("[DorisStreamLoader] Stream load failed: label={}, failure={}, {}", label, diagnostics.failureSummary(e), diagnostics);
            throw e;
        } catch (Exception e) {
            String failure = diagnostics.failureSummary(e);
            log.warn("[DorisStreamLoader] Stream load failed: label={}, failure={}, {}", label, failure, diagnostics);
            throw new StreamLoadException("Call stream load error: label=" + label + ", " + failure + ", " + diagnostics, e);
        }
    }

    static RespContent validateImport(CloseableHttpResponse response, int rows) throws Exception {
        final int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200) {
            String body = response.getEntity() == null ? "" : EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            String detail = response.getStatusLine() + (body.isEmpty() ? "" : "\n" + body);
            if (DorisExceptionCollector.isTransientHttpStatus(statusCode)) {
                throw new TapPdkRetryableEx("doris", new HttpResponseException(statusCode, detail))
                        .withServerErrorCode(String.valueOf(statusCode));
            }
            // PDK requires the outer TapCodeException to come from its own class loader.
            throw new TapCodeException(DorisStreamLoadHttpException.HTTP_REJECTED,
                    new DorisStreamLoadHttpException(statusCode, detail));
        }
        if (response.getEntity() == null) {
            throw new DorisRetryableException("Missing Stream Load result: " + response.getStatusLine());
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
            if ("Fail".equals(result.getStatus()) && DorisExceptionCollector.isTransientRpc(result.getMessage())) {
                throw new DorisRpcException(loadResult);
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

    private void checkRunning() throws InterruptedException {
        if (closed) throw new IllegalStateException("Doris loader stopped");
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Doris write interrupted");
    }

    public void shutdown() {
        if (buffer != null) buffer.close();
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

        public void writeIntoResultList(WriteListResult<TapRecordEvent> listResult) {
            listResult.incrementInserted(insert);
            listResult.incrementModified(update);
            listResult.incrementRemove(delete);
        }
    }
}
