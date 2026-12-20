package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.connector.doris.streamload.exception.StreamLoadException;
import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.apache.commons.collections4.CollectionUtils;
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
    private static final String TAG = DorisStreamLoader.class.getSimpleName();
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String HTTPS_LOAD_URL_PATTERN = "https://%s/api/%s/%s/_stream_load";
    private static final String HTTP_LOAD_URL_PATTERN = "http://%s/api/%s/%s/_stream_load";
    private static final String LABEL_PREFIX_PATTERN = "tapdata_%s_%s";

    private final DorisConfig dorisConfig;
    private final CloseableHttpClient httpClient;
    private RecordStream recordStream;
    private final int bufferCapacity;

    private boolean loadBatchFirstRecord;
    private AtomicInteger lastEventFlag;
    private final AtomicReference<Set<String>> dataColumns;
    private MessageSerializer messageSerializer;
    private TapTable tapTable;
    private final Metrics metrics;

    public DorisStreamLoader(DorisJdbcContext dorisJdbcContext, CloseableHttpClient httpClient) {
        this.dorisConfig = (DorisConfig) dorisJdbcContext.getConfig();
        this.httpClient = httpClient;
        Integer writeByteBufferCapacity = dorisConfig.getWriteByteBufferCapacity();
        if (null == writeByteBufferCapacity) {
            writeByteBufferCapacity = Constants.CACHE_BUFFER_SIZE;
        } else {
            writeByteBufferCapacity = writeByteBufferCapacity * 1024;
        }
        this.bufferCapacity = writeByteBufferCapacity;
        this.loadBatchFirstRecord = true;
        this.lastEventFlag = new AtomicInteger(0);
        this.dataColumns = new AtomicReference<>();
        initMessageSerializer();
        this.metrics = new Metrics();
    }

    private void initMessageSerializer() {
        DorisConfig.WriteFormat writeFormat = dorisConfig.getWriteFormatEnum();
        TapLogger.info(TAG, "Doris stream load run with {} format", writeFormat);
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
        try {
            TapLogger.debug(TAG, "Batch events length is: {}", tapRecordEvents.size());
            WriteListResult<TapRecordEvent> listResult = writeListResult();
            this.tapTable = table;
            boolean isAgg = DorisTableType.Aggregate.toString().equals(dorisConfig.getUniqueKeyType(table.getId()));
            for (TapRecordEvent tapRecordEvent : tapRecordEvents) {
                byte[] bytes = messageSerializer.serialize(table, tapRecordEvent, isAgg);
                if (needFlush(tapRecordEvent, bytes.length, isAgg)) {
                    flush(table, listResult);
                }
                if (lastEventFlag.get() == 0) {
                    startLoad(tapRecordEvent);
                }
                writeRecord(bytes);
                metrics.increase(tapRecordEvent);
            }
            flush(table, listResult);
            writeListResultConsumer.accept(listResult);
        } catch (Throwable e) {
            if (recordStream != null) recordStream.init();
            throw e;
        }
    }

    public void writeRecord(byte[] record) throws IOException {
        if (loadBatchFirstRecord) {
            loadBatchFirstRecord = false;
        } else {
            recordStream.write(messageSerializer.lineEnd());
        }
        recordStream.write(record);
    }

    public void startLoad(final TapRecordEvent recordEvent) throws IOException {
        // Async windows already own their serialized rows. Allocate the legacy queue only for synchronous writes.
        if (recordStream == null) recordStream = new RecordStream(bufferCapacity, Constants.CACHE_BUFFER_COUNT);
        recordStream.startInput();
        recordStream.write(messageSerializer.batchStart());
        lastEventFlag.set(OperationType.getOperationFlag(recordEvent));
        dataColumns.set(getDataColumns(recordEvent));
        loadBatchFirstRecord = true;
    }

    static Set<String> getDataColumns(TapRecordEvent recordEvent) {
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
        return put(table, dataColumns.get(), null);
    }

    // Async workers share only the client and config. Never install a batch in mutable loader fields.
    RespContent put(TapTable table, Set<String> fields, DorisBatch batch) throws StreamLoadException, DorisRetryableException {
        DorisConfig.WriteFormat writeFormat = dorisConfig.getWriteFormatEnum();
        StreamLoadDiagnostics diagnostics = new StreamLoadDiagnostics();
        String label = null;
        try {
            final String loadUrl = buildLoadUrl(dorisConfig.getDorisHttp(), dorisConfig.getDatabase(), table.getId());
            diagnostics.initialEndpoint = StreamLoadDiagnostics.endpoint(loadUrl);
            diagnostics.batchBytes = batch == null ? recordStream.getContentLength() : batch.size();
            final String prefix = buildPrefix(URLEncoder.encode(table.getId()).replace("%", ""));

            label = prefix + "-" + UUID.randomUUID();
            List<String> columns = new ArrayList<>();
            for (String col : table.getNameFieldMap().keySet()) {
                if (fields.contains(col) || DorisTableType.Aggregate.toString().equals(dorisConfig.getUniqueKeyType(table.getId()))) {
                    columns.add("`" + col + "`");
                }
            }
            // add the DORIS_DELETE_SIGN at the end of the column
            columns.add(Constants.DORIS_DELETE_SIGN);
            HttpPutBuilder putBuilder = new HttpPutBuilder();
            org.apache.http.HttpEntity entity;
            if (batch == null) entity = new ReplayableStreamLoadEntity(recordStream, diagnostics);
            else if (batch.disk != null) entity = batch.disk.request(diagnostics);
            else entity = new ReplayableStreamLoadEntity(batch.body(), diagnostics);
            putBuilder.setUrl(loadUrl)
                    // 前端表单传出来的值和tdd json加载的值可能有差别，如前端传的pwd可能是null，tdd的是空字符串
                    .baseAuth(dorisConfig.getUser(), dorisConfig.getPassword())
                    .addCommonHeader()
                    .addFormat(writeFormat)
                    .addColumns(columns)
                    .setLabel(label)
                    .setEntity(entity);
            Collection<String> primaryKeys = table.primaryKeys(true);
            if (CollectionUtils.isEmpty(primaryKeys)) {
                putBuilder.enableAppend();
            } else {
                if (DorisTableType.Unique.toString().equals(dorisConfig.getUniqueKeyType(table.getId()))) {
                    putBuilder.enableDelete();
                    putBuilder.addPartialHeader();
                } else {
                    putBuilder.enableAppend();
                }
            }
            HttpPut httpPut = putBuilder.build();
            HttpClientContext context = HttpClientContext.create();
            context.setAttribute(StreamLoadDiagnostics.KEY, diagnostics);
            TapLogger.debug(TAG, "Stream load start: label={}, endpoint={}, bytes={}, repeatable=true",
                    label, StreamLoadDiagnostics.endpoint(loadUrl), entity.getContentLength());
            try (CloseableHttpResponse execute = httpClient.execute(httpPut, context)) {
                RespContent result = batch == null ? handlePreCommitResponse(execute)
                        : validateImport(execute, batch.rows());
                if (diagnostics.bodyWrites > 1) {
                    TapLogger.warn(TAG, "Stream load recovered after body replay: label={}, {}", label, diagnostics);
                } else {
                    TapLogger.debug(TAG, "Stream load completed: label={}, {}", label, diagnostics);
                }
                return result;
            }
        } catch (DorisRetryableException e) {
            TapLogger.warn(TAG, "Stream load failed: label={}, exception={}, {}", label, e.getClass().getSimpleName(), diagnostics);
            throw e;
        } catch (Exception e) {
            TapLogger.warn(TAG, "Stream load failed: label={}, exception={}, cause={}, {}", label,
                    e.getClass().getSimpleName(), e.getCause() == null ? "none" : e.getCause().getClass().getSimpleName(), diagnostics);
            throw new StreamLoadException(String.format("Call stream load error: %s", e.getMessage()), e);
        }
    }

    public RespContent handlePreCommitResponse(CloseableHttpResponse response) throws Exception {
        final int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200 || response.getEntity() == null) {
            throw new DorisRetryableException("Stream load error: " + response.getStatusLine().toString());
        }
        String loadResult = EntityUtils.toString(response.getEntity());

        RespContent respContent = OBJECT_MAPPER.readValue(loadResult, RespContent.class);
        if (!respContent.isSuccess() && !"Publish Timeout".equals(respContent.getStatus())) {
            if (respContent.getMessage().toLowerCase().contains("too many filtered rows")
                    || respContent.getMessage().toLowerCase().contains("access denied")) {
                throw new StreamLoadException("Stream load failed | Error: " + loadResult);
            }
            throw new DorisRetryableException(loadResult);
        }
        return respContent;
    }

    static RespContent validateImport(CloseableHttpResponse response, int rows) throws Exception {
        final int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200 || response.getEntity() == null) {
            throw new DorisRetryableException("Stream load error: " + response.getStatusLine().toString());
        }
        JsonNode body = OBJECT_MAPPER.readTree(EntityUtils.toString(response.getEntity()));
        if (body == null || !body.isObject()) throw new StreamLoadException("Missing Stream Load result");
        RespContent result = OBJECT_MAPPER.treeToValue(body, RespContent.class);
        if (!"Success".equals(result.getStatus())) {
            String reason = result.getMessage();
            if ("Fail".equals(result.getStatus()) && matches(body, "NumberLoadedRows", 0)
                    && reason != null && reason.contains("[E-235]") && reason.contains("version count")) {
                throw new DorisVersionLimit(reason);
            }
            if ("Fail".equals(result.getStatus()) && matches(body, "TxnId", -1)
                    && matches(body, "NumberTotalRows", 0) && matches(body, "NumberLoadedRows", 0)) {
                DorisRequestLimit.check(result.getMessage());
            }
            throw new StreamLoadException("Stream load not confirmed: " + result.getStatus() + " " + result.getMessage());
        }
        if (!matches(body, "NumberTotalRows", rows) || !matches(body, "NumberLoadedRows", rows)
                || !matches(body, "NumberFilteredRows", 0) || !matches(body, "NumberUnselectedRows", 0)) {
            throw new StreamLoadException("Doris did not confirm all " + rows + " rows");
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
        // the stream is not started yet, no response to get
        if (lastEventFlag.get() == 0) {
            return null;
        }
        try {
            recordStream.write(messageSerializer.batchEnd());
            recordStream.endInput();
            RespContent respContent = put(table);
            TapLogger.info(TAG, "Execute stream load response: status={}", respContent.getStatus());
            if (null != listResult) {
                metrics.writeIntoResultList(listResult);
                metrics.clear();
            }
            return respContent;
        } catch (DorisRetryableException e) {
            throw e;
        } catch (Exception e) {
            throw new DorisRuntimeException(e);
        } finally {
            lastEventFlag.set(0);
            recordStream.setContentLength(0L);
        }
    }

    public void shutdown() {
        try {
//            this.stopLoad();
            this.httpClient.close();
        } catch (Exception ignored) {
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

    protected boolean needFlush(TapRecordEvent recordEvent, int length, boolean noNeed) {
        int lastEventType = lastEventFlag.get();
        return lastEventType > 0 && !getDataColumns(recordEvent).equals(dataColumns.get()) && !noNeed
                || (recordStream != null && !recordStream.canWrite(length));
    }

    private void stopLoad() throws DorisRetryableException {
        if (null != tapTable) {
            flush(tapTable);
        }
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

    static class Metrics {
        private long insert = 0L;
        private long update = 0L;
        private long delete = 0L;

        public Metrics() {
        }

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
