package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.tapdata.connector.doris.DorisConnector;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.DorisStreamLoadHttpException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.utils.RetryUtils;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@Timeout(35)
class DorisSynchronousWriteTest {
    private static final String VERSION_LIMIT_RESPONSE = "{\"Status\":\"Fail\",\"TxnId\":42,\"NumberLoadedRows\":0,"
            + "\"Message\":\"[E-235]version count: 7, exceed limit: 6, tablet: 12345\"}";
    private final Log log = mock(Log.class);
    private final ObjectMapper json = new ObjectMapper();
    private final List<Integer> sizes = new CopyOnWriteArrayList<>();
    private final List<String> columnHeaders = new CopyOnWriteArrayList<>();
    private final List<JsonNode> jsonBatches = new CopyOnWriteArrayList<>();
    private final List<String> mergeTypes = new CopyOnWriteArrayList<>();
    private final List<String> csvRows = new CopyOnWriteArrayList<>();
    private CountDownLatch received = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final TapTable table = table("orders");
    private final DorisConfig config = new DorisConfig();
    private final ExecutorService handlers = Executors.newFixedThreadPool(3);
    private HttpServer server;
    private final DorisWriteCoordinator coordinator = new DorisWriteCoordinator();
    private DorisStreamLoader writer;
    private DorisJdbcContext jdbc;
    private volatile boolean block;
    private volatile boolean reject;
    private volatile String secondResponse;
    private volatile String failureResponse;
    private volatile int status = 200;
    private volatile long beLimit;
    private volatile boolean ambiguous;
    private final List<Integer> loaded = new CopyOnWriteArrayList<>();

    private static TapTable table(String id) {
        return new TapTable(id, id).add(new TapField("id", "bigint").primaryKeyPos(1))
                .add(new TapField("note", "string"));
    }

    @BeforeEach
    void setup() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/", this::respond);
        server.setExecutor(handlers);
        server.start();
        config.setDorisHttp("127.0.0.1:" + server.getAddress().getPort());
        config.setWriteByteBufferCapacity(10240);
        config.setUser("test");
        config.setDatabase("test");
        configure(new DataMap());
    }

    private void configure(DataMap settings) {
        if (writer != null) writer.shutdown();
        config.load(settings);
        jdbc = mock(DorisJdbcContext.class);
        when(jdbc.getConfig()).thenReturn(config);
        writer = new DorisStreamLoader(jdbc, new HttpUtil().getHttpClient(), log, new DorisWriteStats(), coordinator);
    }

    @AfterEach
    void teardown() {
        release.countDown();
        if (writer != null) writer.shutdown();
        if (server != null) server.stop(0);
        handlers.shutdownNow();
    }

    private void respond(HttpExchange request) throws IOException {
        try {
            columnHeaders.add(request.getRequestHeaders().getFirst("columns"));
            mergeTypes.add(request.getRequestHeaders().getFirst("merge_type"));
            JsonNode data;
            if ("csv".equals(request.getRequestHeaders().getFirst("format"))) {
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(request.getRequestBody(), StandardCharsets.UTF_8));
                List<String> lines = reader.lines().collect(java.util.stream.Collectors.toList());
                csvRows.addAll(lines);
                data = json.valueToTree(lines);
            } else {
                data = json.readTree(request.getRequestBody());
                jsonBatches.add(data);
            }
            int rows = data.size();
            sizes.add(rows);
            received.countDown();
            if (block && !release.await(20, TimeUnit.SECONDS)) return;
            String result = "{\"Status\":\"Success\",\"NumberTotalRows\":" + rows
                    + ",\"NumberLoadedRows\":" + (reject ? 0 : rows)
                    + ",\"NumberFilteredRows\":0,\"NumberUnselectedRows\":0}";
            if (secondResponse != null && sizes.size() == 2) result = secondResponse;
            if (beLimit > 0) {
                long length = Long.parseLong(request.getRequestHeaders().getFirst("Content-Length"));
                if (length > beLimit) {
                    result = "{\"Status\":\"Fail\",\"TxnId\":" + (ambiguous ? 42 : -1)
                            + ",\"NumberTotalRows\":0,\"NumberLoadedRows\":0,\"Message\":\"json body size "
                            + length + " exceed BE's conf `streaming_load_json_max_mb` " + beLimit + ".\"}";
                } else {
                    data.forEach(item -> loaded.add(item.path("id").asInt()));
                }
            }
            if (failureResponse != null) result = failureResponse;
            byte[] bytes = result.getBytes(StandardCharsets.UTF_8);
            request.sendResponseHeaders(status, bytes.length);
            request.getResponseBody().write(bytes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            request.close();
        }
    }

    private static TapRecordEvent row(int id, String note) {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("id", id);
        if (note != null) values.put("note", note);
        TapInsertRecordEvent event = new TapInsertRecordEvent().init().after(values);
        event.addInfo("syncStage", "CDC");
        return event;
    }

    private void submit(TapTable target, TapRecordEvent... rows) throws Throwable {
        writer.writeRecord(Arrays.asList(rows), target, result -> assertNotNull(result));
    }

    private RetryOptions retryOptions(Throwable failure) throws Throwable {
        ConnectorFunctions functions = new ConnectorFunctions();
        new DorisConnector().registerCapabilities(functions, new TapCodecsRegistry());
        return functions.getErrorHandleFunction().needRetry(mock(TapConnectorContext.class),
                PDKMethod.TARGET_WRITE_RECORD, failure);
    }

    @Test
    void readTimeoutAfterBodyIsMarkedWithoutResending() throws Throwable {
        block = true;
        try (CloseableHttpClient client = HttpClients.custom().disableAutomaticRetries()
                .setDefaultRequestConfig(RequestConfig.custom().setSocketTimeout(500).build()).build()) {
            writer.shutdown();
            writer = new DorisStreamLoader(jdbc, client, log);
            TapPdkRetryableEx failure = assertThrows(TapPdkRetryableEx.class, () -> submit(table, row(1, "first")));
            assertTrue(failure.getCause().getCause() instanceof SocketTimeoutException);
            assertTrue(retryOptions(failure).isNeedRetry());
            assertEquals(Collections.singletonList(1), sizes);
            verify(log, never()).error(anyString(), any(Throwable.class));
        } finally {
            release.countDown();
        }
    }

    @Test
    void cdcBlocksUntilResponseAndNeverAcknowledgesRejectedRows() throws Exception {
        block = reject = true;
        AtomicInteger acknowledgements = new AtomicInteger();
        FutureTask<Throwable> call = new FutureTask<>(() -> {
            try {
                writer.writeRecord(Collections.singletonList(row(1, "first")), table,
                        result -> acknowledgements.incrementAndGet());
                return null;
            } catch (Throwable failure) {
                return failure;
            }
        });
        handlers.submit(call);
        assertTrue(received.await(5, TimeUnit.SECONDS));
        assertFalse(call.isDone());
        assertEquals(0, acknowledgements.get());
        release.countDown();
        assertNotNull(call.get(5, TimeUnit.SECONDS));
        assertEquals(0, acknowledgements.get());
        assertEquals(Collections.singletonList(1), sizes);
    }

    @Test
    void concurrentEngineCallsWaitForDorisWithoutOffsetCallback() throws Throwable {
        DorisConnector connector = new DorisConnector();
        ConnectorFunctions functions = new ConnectorFunctions();
        connector.registerCapabilities(functions, new TapCodecsRegistry());
        TapConnectorContext context = mock(TapConnectorContext.class);
        when(context.getConnectionConfig()).thenReturn(new DataMap().kv("dorisHttp", config.getDorisHttp())
                .kv("database", "test").kv("user", "test"));
        when(context.getNodeConfig()).thenReturn(new DataMap().kv("flushTimeoutSeconds", 300));
        when(context.getLog()).thenReturn(log);
        connector.onStart(context);

        ExecutorService callers = Executors.newFixedThreadPool(2);
        AtomicInteger completed = new AtomicInteger();
        block = true;
        received = new CountDownLatch(2);
        try {
            List<FutureTask<Throwable>> calls = new ArrayList<>();
            for (int i = 1; i <= 2; i++) {
                List<TapRecordEvent> input = Collections.singletonList(row(i, "parallel"));
                FutureTask<Throwable> call = new FutureTask<>(() -> {
                    try {
                        functions.getWriteRecordFunction().writeRecord(context, input, table,
                                result -> completed.incrementAndGet());
                        return null;
                    } catch (Throwable failure) {
                        return failure;
                    }
                });
                calls.add(call);
                callers.submit(call);
            }
            assertTrue(received.await(8, TimeUnit.SECONDS));
            assertEquals(0, completed.get());
            release.countDown();
            for (FutureTask<Throwable> call : calls) assertNull(call.get(5, TimeUnit.SECONDS));
            assertEquals(2, completed.get());
            verify(context).getFlushOffsetCallback();
        } finally {
            release.countDown();
            callers.shutdownNow();
            connector.onStop(context);
        }
    }

    @Test
    void learnsSmallerRequestSizeOnlyForTheNextEngineCall() throws Throwable {
        beLimit = 100;
        String value = String.join("", Collections.nCopies(32, "x"));
        TapRecordEvent[] input = {row(1, value), row(2, value)};
        assertThrows(DorisRequestLimit.class, () -> submit(table, input));
        assertEquals(Collections.singletonList(2), sizes);
        // The connector discards a failed loader. Only the size hint survives.
        configure(new DataMap());
        submit(table, input);
        assertEquals(Arrays.asList(2, 1, 1), sizes);
        assertEquals(Arrays.asList(1, 2), loaded);
    }

    @Test
    void ambiguousSizeRejectionDoesNotChangeTheNextBatch() throws Throwable {
        beLimit = 100;
        ambiguous = true;
        String value = String.join("", Collections.nCopies(32, "x"));
        TapRecordEvent[] input = {row(1, value), row(2, value)};
        DorisRetryableException error = assertThrows(DorisRetryableException.class, () -> submit(table, input));
        assertTrue(error.getMessage().contains("TxnId"));
        beLimit = 0;
        submit(table, input);
        assertEquals(Arrays.asList(2, 2), sizes);
    }

    @Test
    void csvAndAggregateRowsKeepTheirColumnOrder() throws Throwable {
        configure(new DataMap().kv("writeFormat", "csv"));
        submit(table, row(1, "a"), row(2, "b"), row(3, null));
        assertEquals(Arrays.asList(2, 1), sizes);
        assertEquals(Arrays.asList("1||%%||a||%%||0", "2||%%||b||%%||0", "3||%%||0"), csvRows);

        configure(new DataMap().kv("writeFormat", "csv").kv("uniqueKeyType", "Aggregate"));
        sizes.clear();
        csvRows.clear();
        submit(table, row(1, "a"), row(2, null));
        assertEquals(Collections.singletonList(2), sizes);
        assertEquals("2||%%||" + Constants.NULL_VALUE + "||%%||0", csvRows.get(1));
    }

    @Test
    void serialCdcCallsAreAcknowledgedIndividually() throws Throwable {
        AtomicInteger completed = new AtomicInteger();
        for (int i = 1; i <= 3; i++) {
            writer.writeRecord(Collections.singletonList(row(i, "v")), table,
                    result -> completed.incrementAndGet());
            assertEquals(i, sizes.size());
            assertEquals(i, completed.get());
        }
    }

    @Test
    void cdcAndSnapshotUseTheSameSizeLimit() throws Throwable {
        config.setWriteByteBufferCapacity(1);
        configure(new DataMap().kv("asyncCacheMode", "disk").kv("flushTimeoutSeconds", 300));
        String value = String.join("", Collections.nCopies(700, "x"));
        for (String stage : Arrays.asList("CDC", "INITIAL_SYNC")) {
            TapRecordEvent first = row(1, value);
            TapRecordEvent second = row(2, value);
            first.addInfo("syncStage", stage);
            second.addInfo("syncStage", stage);
            sizes.clear();
            submit(table, first, second);
            assertEquals(Arrays.asList(1, 1), sizes);
        }
    }

    @Test
    void brpcFailureKeepsResponseAndStack() throws Throwable {
        failureResponse = "{ \"Status\":\"Fail\", \"TxnId\":42, \"Message\":\"[BRPC_ERROR]RPC timeout\" }";
        TapPdkRetryableEx failure = assertThrows(TapPdkRetryableEx.class, () -> submit(table, row(1, "test")));
        assertEquals(failureResponse, failure.getCause().getMessage());
        assertTrue(failure.simpleStack().contains("DorisRpcException"));
        assertTrue(failure.simpleStack().contains("DorisStreamLoader.validateImport"));
        assertEquals(Collections.singletonList(1), sizes);
    }

    @Test
    void writePropagatesTemporaryHttpFailuresWithoutRetryingPermanentErrors() throws Throwable {
        ConnectorFunctions functions = new ConnectorFunctions();
        new DorisConnector().registerCapabilities(functions, new TapCodecsRegistry());
        ConnectorNode node = mock(ConnectorNode.class);
        when(node.getConnectorFunctions()).thenReturn(functions);
        when(node.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        for (int code : new int[]{408, 429, 502, 503, 504, 400, 401, 403, 404, 500}) {
            configure(new DataMap());
            sizes.clear();
            status = code;
            failureResponse = "HTTP error body " + code;
            boolean retry = Arrays.asList(408, 429, 502, 503, 504).contains(code);
            TapCodeException failure = assertThrows(TapCodeException.class, () -> submit(table, row(1, "test")));
            assertEquals(retry, retryOptions(failure).isNeedRetry());
            if (!retry) {
                assertEquals(TapCodeException.class, failure.getClass());
                assertEquals(code, ((DorisStreamLoadHttpException) failure.getCause()).getStatus());
            }
            assertTrue(failure.simpleStack().contains(failureResponse), failure.simpleStack());
            assertTrue(failure.simpleStack().contains("DorisStreamLoader.validateImport"));
            if (!retry || code == 503) {
                TapLogger.LogListener listener = mock(TapLogger.LogListener.class);
                AtomicInteger calls = new AtomicInteger();
                PDKMethodInvoker invoker = PDKMethodInvoker.create().retryTimes(1).retryPeriodSeconds(1)
                        .logListener(listener)
                        .runnable(() -> {
                            calls.incrementAndGet();
                            throw failure;
                        });
                assertSame(failure, assertThrows(TapCodeException.class,
                        () -> RetryUtils.autoRetry(node, PDKMethod.TARGET_WRITE_RECORD, invoker)));
                assertEquals(retry ? 2 : 1, calls.get());
                if (retry) {
                    verify(listener).warn(contains(failureResponse));
                } else {
                    verify(listener, never()).warn(anyString());
                }
            }
            assertEquals(Collections.singletonList(1), sizes);
        }
    }

    @Test
    void readsByteCountsFromLegacyAndReadableDorisErrors() {
        for (String message : Arrays.asList(
                "The size of this batch exceed the max size [1048576]  of json type data  data [ 1200001 ].",
                "[E-217]json body size 1200001 bytes (1.14 MiB) exceeds the limit of 1048576 bytes (1 MiB) "
                        + "set by BE's conf streaming_load_json_max_mb.")) {
            DorisRequestLimit error = assertThrows(DorisRequestLimit.class, () -> DorisRequestLimit.check(message));
            assertEquals(1048576, error.limit);
            assertEquals(1200001, error.sent);
        }
    }

    private static final String UNIQUE_DDL = "CREATE TABLE `orders` (\n  `id` VARCHAR(36) NOT NULL,\n  `note` STRING NULL\n"
            + ") ENGINE=OLAP\nUNIQUE KEY(`id`)\nPROPERTIES (\n\"enable_unique_key_merge_on_write\" = \"true\"\n)";
    private static final String BIGINT_DDL = UNIQUE_DDL.replace("VARCHAR(36)", "BIGINT")
            .replace("`note` STRING NULL", "`note` STRING NULL,\n  `state` STRING NULL");

    private static TapUpdateRecordEvent update(Object id, String field) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", id);
        after.put(field, null);
        TapUpdateRecordEvent event = new TapUpdateRecordEvent().init()
                .before(Collections.singletonMap("id", id)).after(after);
        event.setTableId("orders");
        event.addInfo("syncStage", "CDC");
        return event;
    }

    @Test
    void keepsOnlyLastProjectedUpdateInLastOccurrenceOrderWithinCall() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        sizes.clear();
        jsonBatches.clear();
        TapUpdateRecordEvent first = update(1, "note");
        first.getAfter().put("note", "old");
        TapUpdateRecordEvent second = update(2, "note");
        second.getAfter().put("note", "keep");
        TapUpdateRecordEvent last = update(1L, "note");
        last.getAfter().put("unmapped", "ignore");
        submit(table, first, second, last);
        assertEquals(Collections.singletonList(2), sizes);
        JsonNode batch = jsonBatches.get(0);
        assertEquals(Arrays.asList("2", "1"), batch.findValuesAsText("id"));
        assertEquals("keep", batch.get(0).get("note").asText());
        assertTrue(batch.get(1).get("note").isNull());
        assertFalse(batch.get(1).has("unmapped"));
        verify(jdbc, times(1)).showCreateTable("orders");
    }

    @Test
    void keepsAllRowsWhenPhysicalKeyOrUpdateSemanticsAreUncertain() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL, BIGINT_DDL + " ON UPDATE CURRENT_TIMESTAMP",
                BIGINT_DDL).thenThrow(new java.sql.SQLException("DDL unavailable"));
        TapTable target = table("orders").add(new TapField("is_delete", "string"));
        for (String column : Arrays.asList("note", "note", "is_delete", "note")) {
            sizes.clear();
            submit(target, update(1, column), update(1, column));
            assertEquals(2, sizes.stream().mapToInt(Integer::intValue).sum());
        }
    }

    @Test
    void neverCollapsesMixedCallsEvenWhenRowsHaveIdenticalColumns() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable target = table("orders").add(new TapField("state", "string"));
        Map<String, Object> image = new LinkedHashMap<>();
        image.put("id", 1);
        image.put("note", "old");
        for (TapRecordEvent other : Arrays.asList(row(1, "insert"), delete(image), update(1, "state"))) {
            sizes.clear();
            submit(target, update(1, "note"), update(1, "note"), other, update(1, "note"));
            assertEquals(Arrays.asList(1, 1, 1, 1), sizes);
        }
    }

    @Test
    void unsafeKeyAnywhereDisablesLastUpdateForTheEntireCall() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapUpdateRecordEvent changed = update(3, "note");
        changed.before(Collections.singletonMap("id", 2));
        submit(table, update(1, "note"), update(1L, "note"), changed, update(1, "note"));
        assertEquals(4, sizes.stream().mapToInt(Integer::intValue).sum());
    }

    @Test
    void explicitFalsePreservesEveryUpdate() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", false));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(table, update(1, "note"), update(1, "note"));
        assertEquals(Arrays.asList(1, 1), sizes);
    }

    @Test
    void synchronousWriterAlsoSplitsByTargetColumns() throws Throwable {
        TapUpdateRecordEvent extra = update(2, "note");
        extra.getAfter().put("aux", "unmapped");
        DorisStreamLoader loader = new DorisStreamLoader(jdbc, new HttpUtil().getHttpClient(), log);
        try {
            loader.writeRecord(Arrays.asList(update(1, "note"), extra, update(3, "note"), row(4, null)), table, result -> {});
            checkProjectedLoads(extra);
        } finally {
            loader.shutdown();
        }
    }

    private void checkProjectedLoads(TapUpdateRecordEvent extra) {
        assertEquals(Arrays.asList(3, 1), sizes);
        assertEquals(Arrays.asList("`id`,`note`,__DORIS_DELETE_SIGN__", "`id`,__DORIS_DELETE_SIGN__"), columnHeaders);
        assertEquals("unmapped", extra.getAfter().get("aux"));
        assertFalse(jsonBatches.get(0).get(1).has("aux"));
        assertTrue(jsonBatches.get(0).get(1).get("note").isNull());
        assertFalse(jsonBatches.get(1).get(0).has("note"));
    }

    private static TapDeleteRecordEvent delete(Map<String, Object> before) {
        TapDeleteRecordEvent event = new TapDeleteRecordEvent().init().before(before);
        event.addInfo("syncStage", "CDC");
        return event;
    }

    @Test
    void schedulesDeletesAndReinsertsByKeyWithinCall() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        sizes.clear();
        jsonBatches.clear();
        TapTable target = table("orders").add(new TapField("state", "string"));
        List<TapRecordEvent> events = new ArrayList<>();
        for (int id = 1; id <= 24; id++) {
            Collections.addAll(events, row(id, "old"), update(id, "state"));
            Collections.addAll(events, delete(Collections.singletonMap("id", id)));
            Collections.addAll(events, row(id, "new"), update(id, "state"));
            if (id % 2 == 0) Collections.addAll(events, delete(Collections.singletonMap("id", id)));
        }
        writer.writeRecord(events, target, result -> {});
        assertEquals(Arrays.asList(24, 24, 24, 24, 24, 12), sizes);
        for (int i = 0; i < sizes.size(); i++) {
            for (int n = 0; n < sizes.get(i); n++) {
                JsonNode row = jsonBatches.get(i).get(n);
                assertEquals(String.valueOf((n + 1) * (i == 5 ? 2 : 1)), row.get("id").asText());
                assertEquals(i % 3 == 2 ? 1 : 0, row.get(Constants.DORIS_DELETE_SIGN).asInt());
                if (i % 3 == 0) assertEquals(i == 0 ? "old" : "new", row.get("note").asText());
                if (i % 3 == 1) assertTrue(row.get("state").isNull());
            }
        }
    }

    @Test
    void groupsFullImageDeletesWithIndependentInsertsButNeverTheirOwnReinsert() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 1L);
        before.put("note", "old");
        submit(table("orders"), delete(before), row(2, "another"), row(1, "new"));
        assertEquals(Arrays.asList(2, 1), sizes);
        assertEquals(Arrays.asList("MERGE", "MERGE"), mergeTypes);
        assertEquals(1, jsonBatches.get(0).get(0).get(Constants.DORIS_DELETE_SIGN).asInt());
        assertEquals(0, jsonBatches.get(0).get(1).get(Constants.DORIS_DELETE_SIGN).asInt());
        assertEquals("new", jsonBatches.get(1).get(0).get("note").asText());
    }

    @Test
    void missingDeleteKeyStillPreventsReordering() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(table("orders"), row(1, "before"), delete(Collections.singletonMap("note", "unknown")), row(2, "after"));
        assertEquals(Arrays.asList(1, 1, 1), sizes);
        assertEquals(1, jsonBatches.get(1).get(0).get(Constants.DORIS_DELETE_SIGN).asInt());
    }

    @Test
    void preservesCrossedDependenciesAndSplitsRepeatedKeysInOneShape() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable target = table("orders").add(new TapField("state", "string"));
        submit(target, update(1, "note"), update(2, "state"), update(1L, "state"),
                update(2L, "note"), update(3, "note"));
        assertEquals(Arrays.asList(2, 2, 1), sizes);
        assertEquals(Arrays.asList("1", "3"), jsonBatches.get(0).findValuesAsText("id"));
        assertEquals(Arrays.asList("2", "1"), jsonBatches.get(1).findValuesAsText("id"));
        assertEquals("2", jsonBatches.get(2).get(0).get("id").asText());
        sizes.clear();
        submit(target, update(1, "note"), update(1L, "note"), update(2, "note"));
        assertEquals(Arrays.asList(2, 1), sizes);
    }

    @Test
    void tracksCompositeKeysByTypedValuesAndRejectsPhysicalKeyMismatches() throws Throwable {
        TapTable t = table("orders").add(new TapField("tenant", "int").primaryKeyPos(2))
                .add(new TapField("state", "string"));
        String ddl = BIGINT_DDL.replace("  `note`", "  `tenant` INT NOT NULL,\n  `note`")
                .replace("KEY(`id`)", "KEY(`id`, `tenant`)");
        when(jdbc.showCreateTable("orders")).thenReturn(ddl, BIGINT_DDL);
        for (int pass = 0; pass < 2; pass++) {
            sizes.clear();
            List<TapRecordEvent> events = new ArrayList<>();
            for (int tenant = 1; tenant <= 3; tenant++) {
                for (String field : Arrays.asList("note", "state")) {
                    TapUpdateRecordEvent event = update(1, field);
                    event.getAfter().put("tenant", tenant);
                    event.before(new LinkedHashMap<>(event.getAfter()));
                    events.add(event);
                }
            }
            writer.writeRecord(events, t, result -> {});
            assertEquals(pass == 0 ? Arrays.asList(3, 3) : Collections.nCopies(6, 1), sizes);
        }
    }

    @Test
    void randomizedPartialUpdatesKeepEachKeysEntireHistory() throws Throwable {
        TapTable t = table("orders").add(new TapField("state", "string"));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        java.util.Random random = new java.util.Random(13489);
        Map<String, List<String>> expected = new LinkedHashMap<>();
        List<TapRecordEvent> events = new ArrayList<>();
        for (int i = 0; i < 5000; i++) {
            int id = random.nextInt(250);
            String field = random.nextBoolean() ? "note" : "state";
            TapUpdateRecordEvent event = update(id, field);
            String value = i % 11 == 0 ? null : String.valueOf(i);
            event.getAfter().put(field, value);
            expected.computeIfAbsent(String.valueOf(id), k -> new ArrayList<>()).add(field + "=" + value);
            events.add(event);
        }
        writer.writeRecord(events, t, result -> {});
        Map<String, List<String>> actual = new LinkedHashMap<>();
        for (JsonNode batch : jsonBatches) {
            java.util.Set<String> ids = new java.util.HashSet<>();
            String field = batch.get(0).has("note") ? "note" : "state";
            for (JsonNode row : batch) {
                String key = row.get("id").asText();
                assertTrue(ids.add(key));
                assertTrue(row.has(field));
                assertFalse(row.has("note") && row.has("state"));
                actual.computeIfAbsent(key, k -> new ArrayList<>()).add(field + "=" + row.get(field).asText());
            }
        }
        assertEquals(expected, actual);
        assertTrue(jsonBatches.size() < 100);
    }
    @Test
    void placesIndependentNoteAfterStateWhenIntegerAndLongRepresentTheSameKey() throws Throwable {
        TapTable target = table("orders").add(new TapField("state", "string"));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(target, update(1, "note"), update(2, "state"), update(2L, "note"));
        assertEquals(Arrays.asList(1, 2), sizes);
        assertTrue(jsonBatches.get(0).get(0).has("state"));
        assertEquals("2", jsonBatches.get(0).get(0).get("id").asText());
        assertEquals(Arrays.asList("1", "2"), jsonBatches.get(1).findValuesAsText("id"));
        assertTrue(jsonBatches.get(1).get(1).has("note"));
    }

    @Test
    void reschedulesBothSidesOfAnUnsafeRowWithoutCrossingIt() throws Throwable {
        TapTable target = table("orders").add(new TapField("state", "string"));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(target, update(1, "note"), update(2, "state"), update(2, "note"),
                update("02", "note"), update(3, "note"), update(4, "state"), update(4, "note"));
        assertEquals(Arrays.asList(1, 2, 1, 1, 2), sizes);
        assertEquals(Arrays.asList("1", "2"), jsonBatches.get(1).findValuesAsText("id"));
        assertEquals("02", jsonBatches.get(2).get(0).get("id").asText());
        assertEquals(Arrays.asList("3", "4"), jsonBatches.get(4).findValuesAsText("id"));
    }

    @Test
    void neverReordersBigintUpdatesWithAmbiguousKeysOrUnverifiedTable() throws Throwable {
        TapTable target = table("orders").add(new TapField("state", "string"));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        for (TapRecordEvent last : Arrays.asList(update("02", "note"),
                update(3, "note").before(null), update(3, "note").before(Collections.singletonMap("id", 2)))) {
            sizes.clear();
            submit(target, update(1, "note"), update(2, "state"), last);
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
        for (String ddl : Arrays.asList(null, UNIQUE_DDL, BIGINT_DDL.replace("true", "false"), BIGINT_DDL + "sequence_col")) {
            when(jdbc.showCreateTable("orders")).thenReturn(ddl);
            sizes.clear();
            submit(target, update(1, "note"), update(2, "state"), update(3, "note"));
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
    }

    @Test
    void publishTimeoutSucceedsWithoutResending() throws Throwable {
        secondResponse = "{\"Status\":\"Publish Timeout\",\"TxnId\":42}";
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(table, row(1, "first"), row(1, "second"));
        assertEquals(Arrays.asList(1, 1), sizes);
    }

    @Test
    void pdkRetryWarningIncludesTabletVersionLimitAndOriginalResponse() throws Throwable {
        ConnectorFunctions functions = new ConnectorFunctions();
        new DorisConnector().registerCapabilities(functions, new TapCodecsRegistry());
        ConnectorNode node = mock(ConnectorNode.class);
        when(node.getConnectorFunctions()).thenReturn(functions);
        when(node.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        TapLogger.LogListener listener = mock(TapLogger.LogListener.class);
        DorisStreamLoader loader = new DorisStreamLoader(jdbc, new HttpUtil().getHttpClient(), log);
        try {
            secondResponse = VERSION_LIMIT_RESPONSE;
            loader.writeRecord(Collections.singletonList(row(1, "first")), table, result -> {});
            List<TapRecordEvent> records = Collections.singletonList(row(2, "second"));
            RetryUtils.autoRetry(node, PDKMethod.TARGET_WRITE_RECORD, PDKMethodInvoker.create()
                    .retryTimes(1).retryPeriodSeconds(1).logListener(listener)
                    .runnable(() -> loader.writeRecord(records, table, result -> {})));
            verify(listener).warn(argThat(message -> message.contains("DorisTabletVersionLimitException")
                    && message.contains(VERSION_LIMIT_RESPONSE)));
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        } finally {
            loader.shutdown();
        }
    }

    @Test
    void delegatesVersionLimitToEngineWithoutResendingOrAdvancingOffset() throws Throwable {
        ConnectorFunctions functions = new ConnectorFunctions();
        new DorisConnector().registerCapabilities(functions, new TapCodecsRegistry());
        secondResponse = VERSION_LIMIT_RESPONSE;
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        AtomicInteger acknowledgements = new AtomicInteger();
        List<TapRecordEvent> events = Arrays.asList(row(1, "first"), row(1, "second"), row(1, "third"));
        DorisTabletVersionLimitException error = assertThrows(DorisTabletVersionLimitException.class,
                () -> writer.writeRecord(events, table, result -> acknowledgements.incrementAndGet()));
        TapCodeException writeError = new TapCodeException("15019", "Failed to write data", error);
        String stack = writeError.simpleStack();
        assertTrue(stack.contains("DorisTabletVersionLimitException"), stack);
        assertTrue(stack.contains(secondResponse), stack);
        assertEquals(secondResponse, error.getMessage());
        assertTrue(functions.getErrorHandleFunction()
                .needRetry(null, PDKMethod.TARGET_WRITE_RECORD, error).isNeedRetry());
        assertTrue(functions.getErrorHandleFunction()
                .needRetry(null, PDKMethod.TARGET_WRITE_RECORD, writeError).isNeedRetry());
        assertEquals(Arrays.asList(1, 1), sizes);
        assertEquals(0, acknowledgements.get());
        writer.writeRecord(events, table, result -> acknowledgements.incrementAndGet());
        assertEquals(1, acknowledgements.get());
    }
}
