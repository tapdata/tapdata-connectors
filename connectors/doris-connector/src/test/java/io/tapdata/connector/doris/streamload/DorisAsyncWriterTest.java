package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.tapdata.connector.doris.DorisConnector;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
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
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.getField;
import static org.springframework.test.util.ReflectionTestUtils.setField;

@Timeout(35)
class DorisAsyncWriterTest {
    private static final String VERSION_LIMIT_RESPONSE = "{\"Status\":\"Fail\",\"TxnId\":42,\"NumberLoadedRows\":0,"
            + "\"Message\":\"[E-235]version count: 7, exceed limit: 6, tablet: 12345\"}";
    private final Log log = mock(Log.class);
    private final ObjectMapper json = new ObjectMapper();
    private final List<Integer> sizes = new CopyOnWriteArrayList<>();
    private final List<String> columnHeaders = new CopyOnWriteArrayList<>();
    private final List<JsonNode> jsonBatches = new CopyOnWriteArrayList<>();
    private final List<String> mergeTypes = new CopyOnWriteArrayList<>();
    private final List<String> csvRows = new CopyOnWriteArrayList<>();
    private final BlockingQueue<Long> confirmed = new LinkedBlockingQueue<>();
    private final CountDownLatch received = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final TapTable table = table("orders");
    private final DorisConfig config = new DorisConfig();
    private final ExecutorService handlers = Executors.newFixedThreadPool(3);
    private final BlockingQueue<String> arrivals = new LinkedBlockingQueue<>();
    private HttpServer server;
    private DorisAsyncWriter writer;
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
        config.setWriteByteBufferCapacity(1);
        config.setUser("test");
        config.setDatabase("test");
        configure(new DataMap());
    }

    private void configure(DataMap settings) {
        if (writer != null) writer.close();
        config.load(settings);
        jdbc = mock(DorisJdbcContext.class);
        when(jdbc.getConfig()).thenReturn(config);
        TapConnectorContext node = mock(TapConnectorContext.class, RETURNS_DEEP_STUBS);
        when(node.getLog()).thenReturn(log);
        when(node.getNodeConfig()).thenReturn(settings);
        when(node.getFlushOffsetCallback()).thenReturn(offset ->
                confirmed.add((Long) ((TapCallbackOffset) offset).get("streamOffset")));
        writer = new DorisAsyncWriter(node, jdbc);
    }

    @AfterEach
    void teardown() {
        release.countDown();
        if (writer != null) writer.close();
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
            arrivals.add(request.getRequestURI().getPath());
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

    private static HeartbeatEvent position(long value) {
        HeartbeatEvent event = new HeartbeatEvent().init().referenceTime(value);
        event.addInfo("syncStage", "CDC");
        event.addInfo("sourceTime", value);
        event.addInfo("streamOffset", value);
        event.addInfo("nodeIds", Collections.singletonList("source"));
        return event;
    }

    private void submit(TapTable target, TapRecordEvent... rows) throws Throwable {
        assertTrue(writer.accept(Arrays.asList(rows), target, result -> assertNotNull(result)));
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
            setField(writer, "uploader", ThreadLocal.withInitial(() -> new DorisStreamLoader(jdbc, client, log)));
            submit(table, row(1, "first"));
            writer.control(position(1));
            TapPdkRetryableEx failure = assertThrows(TapPdkRetryableEx.class, writer::drain);
            assertTrue(failure.getCause().getCause() instanceof SocketTimeoutException);
            assertTrue(retryOptions(failure).isNeedRetry());
            assertEquals(Collections.singletonList(1), sizes);
            assertTrue(confirmed.isEmpty());
            verify(log, never()).error(anyString(), any(Throwable.class));
        } finally {
            release.countDown();
        }
    }

    @Test
    void timerRpcFailureIsReportedToPdkWithoutAnIndependentRetry() throws Throwable {
        configure(new DataMap().kv("flushTimeoutSeconds", 1));
        failureResponse = "{\"Status\":\"Fail\",\"Message\":\"[THRIFT_RPC_ERROR]failed to call frontend service, "
                + "reason: No more data to read.\"}";
        submit(table, row(1, "first"));
        writer.control(position(1));
        verify(log, timeout(5000)).warn(contains("PDK"), any(Throwable.class));
        writer.control(position(2));
        TapPdkRetryableEx failure = assertThrows(TapPdkRetryableEx.class, () -> submit(table, row(2, "next")));
        assertTrue(failure.getCause().getMessage().contains("THRIFT_RPC_ERROR"));
        RetryOptions options = retryOptions(failure);
        assertTrue(options.isNeedRetry());
        assertNull(options.getBeforeRetryMethod());
        assertThrows(TapPdkRetryableEx.class, writer::drain);
        assertEquals(Collections.singletonList(1), sizes);
        assertTrue(confirmed.isEmpty());
        verify(log, never()).error(anyString(), any(Throwable.class));
    }

    @Test
    void drainPropagatesTemporaryHttpFailuresWithoutRetryingPermanentErrors() throws Throwable {
        for (int code : new int[]{408, 429, 502, 503, 504, 400, 401, 403, 404, 500}) {
            configure(new DataMap());
            sizes.clear();
            status = code;
            submit(table, row(1, "test"));
            writer.control(position(1));
            if (Arrays.asList(408, 429, 502, 503, 504).contains(code)) {
                assertTrue(retryOptions(assertThrows(TapPdkRetryableEx.class, writer::drain)).isNeedRetry());
            } else {
                assertFalse(retryOptions(assertThrows(DorisRuntimeException.class, writer::drain)).isNeedRetry());
            }
            assertEquals(Collections.singletonList(1), sizes);
            assertTrue(confirmed.isEmpty());
        }
    }

    @Test
    void learnsRequestLimitWithoutChangingWindowOrRowOrder() throws Throwable {
        for (String mode : Arrays.asList("memory", "disk")) {
            configure(new DataMap().kv("asyncCacheMode", mode));
            sizes.clear();
            loaded.clear();
            beLimit = 128;
            String value = String.join("", Collections.nCopies(40, "x"));
            submit(table, row(1, value), row(2, value), row(3, value));
            writer.control(position(3));
            writer.drain();
            assertEquals(3L, confirmed.poll());
            submit(table, row(4, value), row(5, value));
            writer.drain();
            assertEquals(Arrays.asList(3, 1, 1, 1, 1, 1), sizes);
            assertEquals(Arrays.asList(1, 2, 3, 4, 5), loaded);
        }
    }

    @Test
    void neverSplitsAnAmbiguousRejectionOrConfirmsAnOversizeRow() throws Throwable {
        beLimit = 100;
        ambiguous = true;
        submit(table, row(1, "a"), row(2, String.join("", Collections.nCopies(110, "x"))));
        writer.control(position(2));
        assertThrows(DorisRuntimeException.class, writer::drain);
        assertEquals(Collections.singletonList(2), sizes);
        assertTrue(confirmed.isEmpty());

        configure(new DataMap().kv("asyncCacheMode", "disk"));
        ambiguous = false;
        submit(table, row(1, "a"), row(2, String.join("", Collections.nCopies(110, "x"))));
        writer.control(position(2));
        assertThrows(DorisRuntimeException.class, writer::drain);
        assertEquals(Collections.singletonList(1), loaded);
        assertTrue(confirmed.isEmpty());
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

    @Test
    void hotTableDoesNotFlushColdTableOrPassItsOffset() throws Throwable {
        configure(new DataMap().kv("flushSizeMB", 1));
        submit(table("cold"), row(100, "cold"));
        String payload = String.join("", Collections.nCopies(524288, "x"));
        submit(table, row(1, payload));
        writer.control(position(2));
        submit(table, row(2, payload));
        String path = arrivals.poll(5, TimeUnit.SECONDS);
        assertNotNull(path);
        assertTrue(path.contains(table.getId()));
        assertNull(arrivals.poll(300, TimeUnit.MILLISECONDS));
        assertTrue(confirmed.isEmpty());
        writer.drain();
        assertEquals(3, sizes.size());
        assertEquals(2L, confirmed.poll());
    }

    @Test
    void synchronousBufferDoesNotSplitAsyncPayloads() throws Throwable {
        String payload = String.join("", Collections.nCopies(1500, "x"));
        submit(table, row(1, payload), row(2, payload));
        writer.drain();
        assertEquals(Collections.singletonList(2), sizes);
    }

    @Test
    void byteLimitSplitsBeforeSecondHalfMiBRowEvenWithLargeTableBuffer() throws Throwable {
        config.setWriteByteBufferCapacity(10240);
        configure(new DataMap().kv("flushSizeMB", 1).kv("flushTimeoutSeconds", 10));
        char[] chars = new char[512 * 1024];
        Arrays.fill(chars, 'x');
        String payload = new String(chars);
        submit(table, row(1, payload), row(2, payload));
        assertTrue(received.await(5, TimeUnit.SECONDS));
        assertEquals(Collections.singletonList(1), sizes);
        writer.drain();
        assertEquals(Arrays.asList(1, 1), sizes);
    }

    @Test
    void configuredTimerFlushesSmallBatchWithoutExplicitDrain() throws Throwable {
        configure(new DataMap().kv("flushTimeoutSeconds", 1));
        block = true;
        // Check the timer independently of HTTP startup and callback latency.
        synchronized (writer) {
            submit(table, row(1, null));
            writer.control(position(1));
            ScheduledFuture<?> timer = (ScheduledFuture<?>) getField(pendingWindow(), "deadline");
            assertNotNull(timer);
            assertTrue(timer.getDelay(TimeUnit.MILLISECONDS) <= 1000);
        }
        assertTrue(received.await(12, TimeUnit.SECONDS), "Timer did not send the batch");
        assertTrue(confirmed.isEmpty());
        release.countDown();
        assertEquals(1L, confirmed.poll(6, TimeUnit.SECONDS));
        assertEquals(Collections.singletonList(1), sizes);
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
    void keepsOnlyLastProjectedUpdateInLastOccurrenceOrderAcrossCalls() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode).kv("keepLastSameColumnUpdate", true));
            when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
            sizes.clear();
            jsonBatches.clear();
            TapUpdateRecordEvent first = update(1, "note");
            first.getAfter().put("note", "old");
            TapUpdateRecordEvent second = update(2, "note");
            second.getAfter().put("note", "keep");
            TapUpdateRecordEvent last = update(1L, "note");
            last.getAfter().put("unmapped", "ignore");
            submit(table, first, second);
            submit(table, last);
            writer.control(position(3));
            writer.drain();
            assertEquals(Collections.singletonList(2), sizes);
            JsonNode batch = jsonBatches.get(0);
            assertEquals(Arrays.asList("2", "1"), batch.findValuesAsText("id"));
            assertEquals("keep", batch.get(0).get("note").asText());
            assertTrue(batch.get(1).get("note").isNull());
            assertFalse(batch.get(1).has("unmapped"));
            assertEquals(3L, confirmed.remove().longValue());
            assertTrue(confirmed.isEmpty());
            verify(jdbc, times(1)).showCreateTable("orders");
            verifyWindowCounts(3, 1, 1, 0, 0, 0);
            clearInvocations(log);
        }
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
            writer.drain();
            assertEquals(2, sizes.stream().mapToInt(Integer::intValue).sum());
        }
    }

    @Test
    void splitsRetainedCompositeKeysOnlyAfterTheServerRejectsAnOversizedRequest() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        TapTable target = table("orders").add(new TapField("tenant", "int").primaryKeyPos(2));
        String ddl = BIGINT_DDL.replace("  `note`", "  `tenant` INT NOT NULL,\n  `note`")
                .replace("KEY(`id`)", "KEY(`id`, `tenant`)");
        when(jdbc.showCreateTable("orders")).thenReturn(ddl);
        beLimit = 128;
        for (int tenant : new int[]{1, 2, 1}) {
            TapUpdateRecordEvent event = update(1, "note");
            event.getAfter().put("tenant", tenant);
            event.getAfter().put("note", String.join("", Collections.nCopies(40, "x")));
            event.before(new LinkedHashMap<>(event.getAfter()));
            submit(target, event);
        }
        writer.control(position(3));
        writer.drain();
        assertEquals(Arrays.asList(2, 1, 1), sizes);
        assertEquals(2, jsonBatches.get(1).get(0).get("tenant").asInt());
        assertEquals(1, jsonBatches.get(2).get(0).get("tenant").asInt());
        assertEquals(3L, confirmed.remove().longValue());
        assertTrue(confirmed.isEmpty());
    }

    @Test
    void rejectedLastUpdateNeverConfirmsTheOriginalWindow() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        reject = true;
        submit(table, update(1, "note"), update(1, "note"));
        writer.control(position(2));
        assertThrows(DorisRuntimeException.class, writer::drain);
        assertEquals(Collections.singletonList(1), sizes);
        assertTrue(confirmed.isEmpty());
    }

    @Test
    void neverCollapsesMixedWindowsEvenWhenRowsHaveIdenticalColumns() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable target = table("orders").add(new TapField("state", "string"));
        Map<String, Object> image = new LinkedHashMap<>();
        image.put("id", 1);
        image.put("note", "old");
        for (TapRecordEvent other : Arrays.asList(row(1, "insert"), delete(image), update(1, "state"))) {
            sizes.clear();
            submit(target, update(1, "note"), update(1, "note"), other, update(1, "note"));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1, 1), sizes);
        }
    }

    @Test
    void unsafeKeyAnywhereDisablesLastUpdateForTheEntireWindow() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", true));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapUpdateRecordEvent changed = update(3, "note");
        changed.before(Collections.singletonMap("id", 2));
        submit(table, update(1, "note"), update(1L, "note"), changed, update(1, "note"));
        writer.drain();
        assertEquals(4, sizes.stream().mapToInt(Integer::intValue).sum());
    }

    @Test
    void explicitFalsePreservesEveryUpdate() throws Throwable {
        configure(new DataMap().kv("keepLastSameColumnUpdate", false));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(table, update(1, "note"), update(1, "note"));
        writer.drain();
        assertEquals(Arrays.asList(1, 1), sizes);
    }

    @Test
    void ignoresOnlyUnserializedFieldsWhenSplittingLoads() throws Throwable {
        TapUpdateRecordEvent extra = update(2, "note");
        extra.getAfter().put("aux", "unmapped");
        List<TapRecordEvent> input = Arrays.asList(update(1, "note"), extra, update(3, "note"), row(4, null));
        assertTrue(writer.accept(input, table, result -> {}));
        writer.drain();
        checkProjectedLoads(extra);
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
    void schedulesDeletesAndReinsertsByKeyAcrossCalls() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode).kv("flushTimeoutSeconds", 300));
            when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
            sizes.clear();
            jsonBatches.clear();
            TapTable target = table("orders").add(new TapField("state", "string"));
            for (int id = 1; id <= 24; id++) {
                submit(target, row(id, "old"), update(id, "state"));
                submit(target, delete(Collections.singletonMap("id", id)));
                submit(target, row(id, "new"), update(id, "state"));
                if (id % 2 == 0) submit(target, delete(Collections.singletonMap("id", id)));
            }
            writer.drain();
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
    }

    @Test
    void groupsFullImageDeletesWithIndependentInsertsButNeverTheirOwnReinsert() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 1L);
        before.put("note", "old");
        submit(table("orders"), delete(before), row(2, "another"), row(1, "new"));
        writer.drain();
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
        writer.drain();
        assertEquals(Arrays.asList(1, 1, 1), sizes);
        assertEquals(1, jsonBatches.get(1).get(0).get(Constants.DORIS_DELETE_SIGN).asInt());
    }

    @Test
    void plansHotKeysAcrossCallsWithoutDroppingOrReorderingUpdates() throws Throwable {
        checkHotKeysAcrossCalls(false);
        checkHotKeysAcrossCalls(true);
    }

    private void checkHotKeysAcrossCalls(boolean keepLast) throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode).kv("flushTimeoutSeconds", 300)
                    .kv("keepLastSameColumnUpdate", keepLast));
            when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL);
            sizes.clear();
            jsonBatches.clear();
            TapTable target = varcharTable().add(new TapField("created", "string"));
            for (int id = 0; id < 220; id++) {
                String key = "id-" + id;
                TapInsertRecordEvent insert = (TapInsertRecordEvent) textRow(key, true);
                insert.getAfter().put("created", "keep");
                submit(target, insert);
                for (int n = 1; n <= 24; n++) {
                    TapUpdateRecordEvent change = update(key, "note");
                    if (n != 7) change.getAfter().put("note", String.valueOf(n));
                    submit(target, change);
                }
            }
            writer.control(position(5500));
            writer.drain();
            assertEquals(25, sizes.size());
            assertEquals(Collections.nCopies(25, 220), sizes);
            for (int n = 0; n < 25; n++) {
                for (int id = 0; id < 220; id++) {
                    JsonNode row = jsonBatches.get(n).get(id);
                    assertEquals("id-" + id, row.get("id").asText());
                    assertEquals(n == 0, row.has("created"));
                    if (n == 7) assertTrue(row.get("note").isNull());
                    else assertEquals(n == 0 ? "a" : String.valueOf(n), row.get("note").asText());
                }
            }
            assertEquals(5500L, confirmed.remove().longValue());
            assertTrue(confirmed.isEmpty());
        }
    }

    @Test
    void repeatedInsertsDoNotForceAnotherFullTailOfUpdates() throws Throwable {
        // Reconstructed from the 2,552-row window: 104 inserts and 2,448 updates.
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode).kv("flushTimeoutSeconds", 300));
            when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL);
            sizes.clear();
            jsonBatches.clear();
            TapTable target = varcharTable().add(new TapField("created", "string"));
            int[] beforeRepeat = {0, 0, 2, 5};
            Map<String, List<String>> expected = new LinkedHashMap<>();
            for (int id = 0; id < 100; id++) {
                String key = "id-" + id;
                int extra = id == 5 ? 4 : id == 6 ? 3 : id >= 7 && id <= 10 ? 2 : id >= 11 && id <= 36 ? 1 : 0;
                String prefix = id >= 1 && id <= 4 ? "I" + String.join("", Collections.nCopies(beforeRepeat[id - 1], "U")) : "";
                String pattern = prefix + "I" + String.join("", Collections.nCopies(24 + extra, "U"));
                List<String> history = new ArrayList<>();
                expected.put(key, history);
                for (int step = 0; step < pattern.length(); step++) {
                    String value = pattern.charAt(step) + "-" + step;
                    history.add(value);
                    if (pattern.charAt(step) == 'I') {
                        TapInsertRecordEvent insert = (TapInsertRecordEvent) textRow(key, true);
                        insert.getAfter().put("created", "keep");
                        insert.getAfter().put("note", value);
                        submit(target, insert);
                    } else {
                        TapUpdateRecordEvent change = update(key, "note");
                        change.getAfter().put("note", value);
                        submit(target, change);
                    }
                }
            }
            writer.control(position(2552));
            writer.drain();
            Map<String, List<String>> actual = new LinkedHashMap<>();
            for (JsonNode batch : jsonBatches) {
                java.util.Set<String> seen = new java.util.HashSet<>();
                for (JsonNode row : batch) {
                    String key = row.get("id").asText();
                    String value = row.get("note").asText();
                    assertTrue(seen.add(key));
                    assertEquals(value.startsWith("I"), row.has("created"));
                    actual.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
                }
            }
            assertEquals(expected, actual);
            assertEquals(2552, sizes.stream().mapToInt(Integer::intValue).sum());
            assertEquals(31, sizes.size()); // Longest key has I U*5 I U*24.
            assertEquals(2552L, confirmed.remove().longValue());
            assertTrue(confirmed.isEmpty());
        }
    }

    @Test
    void preservesCrossedDependenciesAndSplitsRepeatedKeysInOneShape() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable target = table("orders").add(new TapField("state", "string"));
        submit(target, update(1, "note"), update(2, "state"), update(1L, "state"),
                update(2L, "note"), update(3, "note"));
        writer.drain();
        assertEquals(Arrays.asList(2, 2, 1), sizes);
        assertEquals(Arrays.asList("1", "3"), jsonBatches.get(0).findValuesAsText("id"));
        assertEquals(Arrays.asList("2", "1"), jsonBatches.get(1).findValuesAsText("id"));
        assertEquals("2", jsonBatches.get(2).get(0).get("id").asText());
        sizes.clear();
        submit(target, update(1, "note"), update(1L, "note"), update(2, "note"));
        writer.drain();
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
            for (int tenant = 1; tenant <= 3; tenant++) {
                for (String field : Arrays.asList("note", "state")) {
                    TapUpdateRecordEvent event = update(1, field);
                    event.getAfter().put("tenant", tenant);
                    event.before(new LinkedHashMap<>(event.getAfter()));
                    submit(t, event);
                }
            }
            writer.drain();
            assertEquals(pass == 0 ? Arrays.asList(3, 3) : Collections.nCopies(6, 1), sizes);
        }
    }

    @Test
    void randomizedPartialUpdatesKeepEachKeysEntireHistory() throws Throwable {
        TapTable t = table("orders").add(new TapField("state", "string"));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        java.util.Random random = new java.util.Random(13489);
        Map<String, List<String>> expected = new LinkedHashMap<>();
        for (int i = 0; i < 5000; i++) {
            int id = random.nextInt(250);
            String field = random.nextBoolean() ? "note" : "state";
            TapUpdateRecordEvent event = update(id, field);
            String value = i % 11 == 0 ? null : String.valueOf(i);
            event.getAfter().put(field, value);
            expected.computeIfAbsent(String.valueOf(id), k -> new ArrayList<>()).add(field + "=" + value);
            submit(t, event);
        }
        writer.drain();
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
    void groupsIndependentBigintUpdatesWithinAndAcrossEngineCalls() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode).kv("flushSizeMB", 100).kv("flushTimeoutSeconds", 300));
            when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
            TapTable target = table("orders").add(new TapField("state", "string"));
            sizes.clear();
            jsonBatches.clear();
            submit(target, update(1, "note"), update(2L, "state"), update(3, "note"));
            submit(target, update(4, "state"), update(5L, "note"), update(6, "state"));
            writer.control(position(6));
            assertTrue(sizes.isEmpty());
            assertTrue(confirmed.isEmpty());
            writer.drain();
            assertEquals(Arrays.asList(3, 3), sizes);
            assertEquals(Arrays.asList("1", "3", "5"), jsonBatches.get(0).findValuesAsText("id"));
            assertEquals(Arrays.asList("2", "4", "6"), jsonBatches.get(1).findValuesAsText("id"));
            assertEquals(Long.valueOf(6), confirmed.poll());
        }
    }

    @Test
    void placesIndependentNoteAfterStateWhenIntegerAndLongRepresentTheSameKey() throws Throwable {
        TapTable target = table("orders").add(new TapField("state", "string"));
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(target, update(1, "note"), update(2, "state"), update(2L, "note"));
        writer.drain();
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
        writer.drain();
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
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
        for (String ddl : Arrays.asList(null, UNIQUE_DDL, BIGINT_DDL.replace("true", "false"), BIGINT_DDL + "sequence_col")) {
            when(jdbc.showCreateTable("orders")).thenReturn(ddl);
            sizes.clear();
            submit(target, update(1, "note"), update(2, "state"), update(3, "note"));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
    }

    private static TapTable varcharTable() {
        return new TapTable("orders", "orders").add(new TapField("id", "varchar(36)").primaryKeyPos(1))
                .add(new TapField("note", "string"));
    }

    private static TapRecordEvent updateText(String before, String after) {
        TapInsertRecordEvent insert = (TapInsertRecordEvent) textRow(after, true);
        TapUpdateRecordEvent event = new TapUpdateRecordEvent().init()
                .before(Collections.singletonMap("id", before)).after(insert.getAfter());
        event.addInfo("syncStage", "CDC");
        return event;
    }

    @Test
    void skipsCandidateBatchesWhenIndependentColumnGroupsReachTheirCombinedBound() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable target = table("orders").add(new TapField("state", "string"));
        DorisWriteSchema schema = new DorisWriteSchema(target, config);
        JsonSerializer serializer = new JsonSerializer();
        List<DorisBatch> parts = new ArrayList<>();
        for (String column : Arrays.asList("note", "state")) {
            int id = parts.size() + 1;
            DorisBatch part = new DorisBatch(1 << 20, serializer, null, schema,
                    new java.util.HashSet<>(Arrays.asList("id", column)));
            part.write(serializer.batchStart());
            for (int i = 0; i < 100; i++) {
                TapUpdateRecordEvent event = update(id, column);
                part.add(event, serializer.serialize(target, event, false));
            }
            parts.add(spy(part));
        }

        DorisAsyncBatchPlanner planner = new DorisAsyncBatchPlanner();
        List<DorisBatch> requests = planner.plan(parts, jdbc, serializer, false);
        assertEquals(100, planner.maxEventsPerKey);
        assertEquals(200, planner.lowerBoundLoads);
        assertEquals(200, requests.size());
        // An unnecessary second pass would create candidate batches and discard them.
        for (DorisBatch part : parts) verify(part, times(100)).emptyJson(serializer);
    }

    @Test
    void reportsIndependentColumnMaximaAndActualRequests() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable target = table("orders").add(new TapField("state", "string"));
        // A single key needs 39 loads, but two inserts and 38 updates need 40.
        for (int i = 0; i < 100; i++) {
            submit(target, row(i, "insert"));
            int updates = i == 0 ? 38 : i == 2 ? 27 : i >= 3 && i <= 7 ? 26 : i >= 8 && i <= 25 ? 25 : 24;
            for (int j = 0; j < updates; j++) {
                // Separate key 1's two inserts by the last update to key 0.
                if (i == 0 && j == 37) submit(target, row(1, "insert"));
                submit(target, update(i, "state"));
            }
        }
        writer.drain();
        assertEquals(2546, sizes.stream().mapToInt(Integer::intValue).sum());
        assertEquals(40, sizes.size());
        verify(jdbc, times(1)).showCreateTable("orders");
        verify(log).info(contains("maxEventsPerKeyAndColumns="), eq("orders"), eq(202), eq(40),
                eq(2446), eq(0), eq(0), eq(64), eq(24), eq(100), eq(39), eq("[2,38]"), eq(40));
        verifyWindowCounts(2546, 40, 40, 0, 0, 0);
    }

    private void verifyWindowCounts(int rows, int attempts, int bound, int gap, int planGap, int extra) {
        verify(log).info(contains("optimizationGap="), eq("orders"), eq(rows), eq(attempts),
                anyInt(), anyInt(), anyInt(), anyLong(), eq("drain"), anyLong(), anyString(),
                eq(attempts), eq(bound), eq(gap), eq(planGap), eq(extra));
    }

    @Test
    void diagnosesCrossedShapesAndStartsFreshOnNextWindow() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable t = table("orders").add(new TapField("state", "string"));
        submit(t, update(1, "note"), update(1, "state"), update(2, "state"), update(2, "note"));
        writer.drain();
        verifyWindowCounts(4, 3, 2, 1, 1, 0);
        submit(t, update(1, "note"), update(1, "note"), update(1, "note"));
        writer.drain();
        verifyWindowCounts(3, 3, 3, 0, 0, 0);
        verify(log).info(contains("maxEventsPerKeyAndColumns="), eq("orders"), eq(1), eq(3),
                eq(2), eq(0), eq(0), eq(3), eq(0), eq(1), eq(3), eq("[3]"), eq(3));
    }

    @Test
    void limitsLoggedColumnDetailsButCountsAllShapes() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        TapTable t = table("orders");
        for (int i = 1; i <= 17; i++) t.add(new TapField("f" + i, "string"));
        for (int i = 1; i <= 17; i++) submit(t, update(1, "f" + i));
        submit(t, update(1, "f1"), update(2, "f17"), update(2, "f17"), update(2, "f17"));
        writer.drain();
        verify(log).info(contains("maxEventsPerKeyAndColumns="), eq("orders"), anyInt(), anyInt(),
                eq(19), eq(0), eq(0), anyInt(), anyInt(), eq(2), eq(18),
                eq("[2,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,+1more]"), eq(20));
    }

    @Test
    void avoidsReportingAnInvalidBoundForUnverifiedOrUnsafeKeys() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(null, BIGINT_DDL);
        submit(table, row(1, "one"), row(2, "two"));
        writer.drain();
        verifyWindowCounts(2, 1, -1, -1, -1, 0);
        submit(table, row(1, "one"), update("01", "note"), row(1, "two"));
        writer.drain();
        verifyWindowCounts(3, 3, -1, -1, -1, 0);
        submit(table, row(3, "three"));
        writer.drain();
        verifyWindowCounts(1, 1, 1, 0, 0, 0);
        verify(jdbc, times(2)).showCreateTable("orders");
    }

    @Test
    void reportsWindowAndStreamLoadToTaskLog() throws Throwable {
        configure(new DataMap().kv("flushSizeMB", 100).kv("flushTimeoutSeconds", 300));
        submit(table, row(1, "first"), row(2, null));
        writer.drain();

        verify(log).info(contains("flushTimeoutSeconds="), eq(100L), eq(300), eq(0L), eq("disk"));
        verify(log, times(2)).debug(contains("Stream load completed"), anyString(), any(StreamLoadDiagnostics.class));
        verify(log).info(contains("columnChanges="), eq("orders"), eq(2), eq(2), eq(0), eq(1),
                eq(0), anyLong(), eq("drain"), anyLong(), eq("disk"),
                eq(2), eq(-1), eq(-1), eq(-1), eq(0));
    }

    @Test
    void publishTimeoutConfirmsOffsetWithoutResending() throws Throwable {
        secondResponse = "{\"Status\":\"Publish Timeout\",\"TxnId\":42}";
        when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
        submit(table, row(1, "first"), row(1, "second"));
        writer.control(position(2));
        writer.drain();
        assertEquals(Arrays.asList(1, 1), sizes);
        assertEquals(Collections.singletonList(2L), new ArrayList<>(confirmed));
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
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode));
            sizes.clear();
            when(jdbc.showCreateTable("orders")).thenReturn(BIGINT_DDL);
            submit(table, row(1, "first"), row(1, "second"), row(1, "third"));
            writer.control(position(3));
            DorisTabletVersionLimitException error = assertThrows(DorisTabletVersionLimitException.class, writer::drain);
            TapCodeException writeError = new TapCodeException("15019", "Failed to write data", error);
            String stack = writeError.simpleStack();
            assertTrue(stack.contains("DorisTabletVersionLimitException"), stack);
            assertTrue(stack.contains(secondResponse), stack);
            assertEquals(secondResponse, error.getMessage());
            assertTrue(functions.getErrorHandleFunction()
                    .needRetry(null, PDKMethod.TARGET_WRITE_RECORD, error).isNeedRetry());
            assertTrue(functions.getErrorHandleFunction()
                    .needRetry(null, PDKMethod.TARGET_WRITE_RECORD, writeError).isNeedRetry());
            assertSame(error, assertThrows(DorisRuntimeException.class, () -> submit(table, row(1, "late"))));
            assertSame(error, assertThrows(DorisRuntimeException.class, () -> writer.control(position(4))));
            assertEquals(Arrays.asList(1, 1), sizes);
            assertTrue(confirmed.isEmpty());
        }
    }

    @Test
    void mergesIndependentUpdatesInMemoryAndOnDiskButNeverAcrossAKeyChange() throws Throwable {
        for (String mode : Arrays.asList("disk", "memory")) {
            configure(new DataMap().kv("asyncCacheMode", mode));
            when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL);
            TapTable target = varcharTable();
            sizes.clear();
            submit(target, updateText("a", "a"), textRow("b", false), updateText("c", "c"));
            writer.drain();
            assertEquals(Arrays.asList(2, 1), sizes);
            sizes.clear();
            submit(target, updateText("a", "a"), textRow("b", false), updateText("a", "c"));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
    }

    @Test
    void keepsOrderWhenPhysicalKeyCannotBeProven() throws Throwable {
        TapTable target = varcharTable();
        for (String ddl : Arrays.asList(null, UNIQUE_DDL.replace("VARCHAR(36)", "BIGINT"),
                UNIQUE_DDL.replace("true", "false"), UNIQUE_DDL.replace("KEY(`id`)", "KEY(`note`)"),
                UNIQUE_DDL.replace("`id` VARCHAR", "`note` VARCHAR"), UNIQUE_DDL + "sequence_col",
                UNIQUE_DDL + "AUTO_INCREMENT", UNIQUE_DDL + "generated always", UNIQUE_DDL + "__DORIS_")) {
            when(jdbc.showCreateTable("orders")).thenReturn(ddl);
            sizes.clear();
            submit(target, textRow("a", true), textRow("b", false), textRow("c", true));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes, ddl);
        }
        when(jdbc.showCreateTable("orders")).thenThrow(new java.sql.SQLException("metadata unavailable"));
        sizes.clear();
        submit(target, textRow("a", true), textRow("b", false), textRow("c", true));
        writer.drain();
        assertEquals(Arrays.asList(1, 1, 1), sizes);
    }

    @Test
    void disallowsAliasingKeysAndHonorsAsyncSize() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL);
        TapTable target = varcharTable();
        for (String key : Arrays.asList("padded ", String.join("", Collections.nCopies(37, "x")))) {
            sizes.clear();
            submit(target, textRow("a", true), textRow(key, false), textRow("c", true));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
        sizes.clear();
        String large = String.join("", Collections.nCopies(600, "x"));
        TapInsertRecordEvent a = (TapInsertRecordEvent) textRow("a", true);
        TapInsertRecordEvent c = (TapInsertRecordEvent) textRow("c", true);
        a.getAfter().put("note", large);
        c.getAfter().put("note", large);
        submit(target, a, textRow("b", false), c);
        writer.drain();
        assertEquals(Arrays.asList(2, 1), sizes);
    }

    private static TapRecordEvent textRow(String id, boolean full) {
        TapInsertRecordEvent event = (TapInsertRecordEvent) row(1, full ? "a" : null);
        event.getAfter().put("id", id);
        return event;
    }

    @Test
    void keepsOtherKeysMergeableAcrossARepeatAndRechecksPhysicalModel() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL, UNIQUE_DDL.replace("UNIQUE", "DUPLICATE"));
        TapTable t = varcharTable();
        submit(t, textRow("a", true), textRow("b", false));
        submit(t, textRow("c", true), textRow("a", false), textRow("d", true));
        writer.drain();
        assertEquals(Arrays.asList(3, 2), sizes);
        assertEquals(Arrays.asList("a", "c", "d"), jsonBatches.get(0).findValuesAsText("id"));
        assertEquals(Arrays.asList("b", "a"), jsonBatches.get(1).findValuesAsText("id"));
        sizes.clear();
        submit(t, textRow("a", true), textRow("b", false), textRow("c", true));
        writer.drain();
        assertEquals(Arrays.asList(1, 1, 1), sizes);
    }

    @Test
    void compactsAcrossEquivalentInstancesButNotAcrossSchemaOrKeyChanges() throws Throwable {
        for (String mode : Arrays.asList("memory", "disk")) {
            configure(new DataMap().kv("asyncCacheMode", mode));
            when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL);
            sizes.clear();
            submit(varcharTable(), textRow("a", true));
            submit(varcharTable(), textRow("b", false));
            submit(varcharTable(), textRow("c", true));
            writer.drain();
            assertEquals(Arrays.asList(2, 1), sizes);

            sizes.clear();
            submit(varcharTable(), textRow("a", true));
            submit(varcharTable(), textRow("b", false));
            submit(varcharTable(), textRow("a", true));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes);

            sizes.clear();
            TapTable mutable = varcharTable();
            submit(mutable, textRow("a", true));
            mutable.getNameFieldMap().get("note").setDataType("varchar(64)");
            submit(mutable, textRow("b", false));
            mutable.getNameFieldMap().get("note").setDataType("string");
            submit(mutable, textRow("c", true));
            writer.drain();
            assertEquals(Arrays.asList(1, 1, 1), sizes);
        }
    }

    @Test
    void resumesCompactionWithinANewSchema() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL);
        TapTable mutable = varcharTable();
        submit(mutable, textRow("a", true));
        mutable.getNameFieldMap().get("note").setDataType("varchar(64)");
        submit(mutable, textRow("b", true), textRow("c", false), textRow("d", true));
        writer.drain();
        assertEquals(Arrays.asList(1, 2, 1), sizes);
    }

    @Test
    void snapshotsTypesKeysAndWriteModeBeforeAsyncUpload() throws Throwable {
        submit(table, row(1, "a"));
        table.getNameFieldMap().get("note").setDataType("datetime");
        submit(table, row(2, "b"));
        table.getNameFieldMap().get("note").setTapType(new TapDateTime());
        submit(table, row(3, "c"));
        table.setLogicPrimaries(Collections.singletonList("note"));
        submit(table, row(4, "d"));
        config.setUniqueKeyType("Duplicate");
        submit(table, row(5, "e"));
        writer.drain();
        assertEquals(Arrays.asList(1, 1, 1, 1, 1), sizes);
        assertEquals(Arrays.asList("MERGE", "MERGE", "MERGE", "MERGE", "APPEND"), mergeTypes);
    }

    @Test
    void csvPreservesOriginalColumnOrderAcrossInPlaceSchemaChanges() throws Throwable {
        configure(new DataMap().kv("writeFormat", "csv"));
        submit(table, row(1, "first"));
        submit(table("orders"), row(2, "second"));
        table.getNameFieldMap().put("id", table.getNameFieldMap().remove("id"));
        submit(table, row(3, "third"));
        writer.drain();
        assertEquals(Arrays.asList(2, 1), sizes);
        assertEquals(Arrays.asList("`id`,`note`,__DORIS_DELETE_SIGN__", "`note`,`id`,__DORIS_DELETE_SIGN__"),
                columnHeaders);
        assertEquals(Arrays.asList("1||%%||first||%%||0", "2||%%||second||%%||0", "third||%%||3||%%||0"), csvRows);
    }

    @Test
    void splitsStayLocalUntilDrainAndOnlyLatestControlIsConfirmed() throws Throwable {
        submit(table, row(1, null));
        submit(table, row(2, null), row(3, "a"), row(4, String.join("", Collections.nCopies(1100, "x"))));
        submit(table("orders"), row(5, "b"));
        writer.control(position(4));
        writer.control(position(5));
        assertTrue(sizes.isEmpty());
        assertTrue(confirmed.isEmpty());
        writer.drain();
        assertEquals(Arrays.asList(2, 3), sizes);
        assertEquals(Collections.singletonList(5L), new ArrayList<>(confirmed));
    }

    @Test
    void timerAcceptsNextWindowButCannotConfirmPastBlockedUpload() throws Throwable {
        configure(new DataMap().kv("flushTimeoutSeconds", 1));
        block = true;
        submit(table, row(1, null));
        writer.control(position(1));
        assertTrue(received.await(12, TimeUnit.SECONDS));
        submit(table("payments"), row(2, null));
        writer.control(position(2));
        assertNull(confirmed.poll(5500, TimeUnit.MILLISECONDS));
        release.countDown();
        assertEquals(1L, confirmed.poll(6, TimeUnit.SECONDS));
        assertEquals(2L, confirmed.poll(6, TimeUnit.SECONDS));
        assertEquals(Arrays.asList(1, 1), sizes);
    }

    @Test
    void diskReusesOrderingAndKeepsTheNextWindowSeparate() throws Throwable {
        configure(new DataMap().kv("asyncCacheMode", "disk").kv("flushTimeoutSeconds", 1));
        block = true;
        submit(table, row(1, null));
        submit(table("other"), row(2, null));
        submit(table, row(3, null));
        writer.control(position(3));
        assertTrue(received.await(6, TimeUnit.SECONDS));
        submit(table, row(4, null));
        writer.control(position(4));
        assertTrue(confirmed.isEmpty());
        release.countDown();
        writer.drain();
        assertEquals(Arrays.asList(3L, 4L), new ArrayList<>(confirmed));
        assertEquals(3, sizes.size());
        assertEquals(2, Collections.max(sizes).intValue());
    }

    private Object pendingWindow() {
        return ((Map<?, ?>) getField(writer, "pending")).get(table.getId());
    }

    private FileChannel pendingChannel() {
        Object file = getField(pendingWindow(), "file");
        assertNotNull(file);
        return (FileChannel) getField(file, "channel");
    }

    @Test
    void diskFailureReleasesBothWindowsBeforeConnectorStop() throws Throwable {
        configure(new DataMap().kv("asyncCacheMode", "disk").kv("flushTimeoutSeconds", 1));
        block = true;
        reject = true;
        submit(table, row(1, null));
        FileChannel uploading = pendingChannel();
        writer.control(position(1));
        submit(table, row(2, null));
        assertTrue(received.await(6, TimeUnit.SECONDS));
        submit(table, row(3, null));
        FileChannel collecting = pendingChannel();
        assertTrue(uploading.isOpen() && collecting.isOpen());
        release.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while ((uploading.isOpen() || collecting.isOpen()) && System.nanoTime() < deadline) Thread.sleep(10);
        assertFalse(uploading.isOpen());
        assertFalse(collecting.isOpen());
        assertTrue(confirmed.isEmpty());
        assertThrows(DorisRuntimeException.class, writer::drain);
    }

    @Test
    void truncatedDiskWindowFailsDrainAndClosesImmediately() throws Throwable {
        configure(new DataMap().kv("asyncCacheMode", "disk"));
        submit(table, row(1, null));
        writer.control(position(1));
        FileChannel file = pendingChannel();
        file.truncate(0);
        assertThrows(java.io.UncheckedIOException.class, writer::drain);
        assertFalse(file.isOpen());
        assertThrows(DorisRuntimeException.class, () -> writer.control(position(2)));
        assertTrue(confirmed.isEmpty());
        assertTrue(sizes.isEmpty());
    }

    @Test
    void diskRejectionDoesNotConfirm() throws Throwable {
        configure(new DataMap().kv("asyncCacheMode", "disk"));
        assertRejection();
    }

    @Test
    void incompleteImportPreventsAllLaterAcknowledgements() throws Throwable {
        configure(new DataMap().kv("asyncCacheMode", "memory"));
        assertRejection();
    }

    private void assertRejection() throws Throwable {
        reject = true;
        submit(table, row(1, null));
        writer.control(position(1));
        assertThrows(DorisRuntimeException.class, writer::drain);
        assertThrows(DorisRuntimeException.class, () -> writer.control(position(2)));
        assertTrue(confirmed.isEmpty());
    }

    @Test
    void untaggedCallDrainsPriorDataWithoutInventingAnOffset() throws Throwable {
        assertFalse(writer.accept(Collections.emptyList(), table, result -> fail()));
        writer.control(new HeartbeatEvent().init());
        submit(table, row(1, null));
        TapRecordEvent snapshot = new TapInsertRecordEvent().init().after(Collections.singletonMap("id", 3));
        assertFalse(writer.accept(Arrays.asList(row(2, null), snapshot), table, result -> fail()));
        writer.drain();
        assertEquals(Collections.singletonList(1), sizes);
        assertTrue(confirmed.isEmpty());
    }

    @Test
    void interruptedDrainRetainsInterruptAndDoesNotConfirmBlockedUpload() throws Throwable {
        block = true;
        submit(table, row(1, null));
        writer.control(position(1));
        FutureTask<Boolean> drain = new FutureTask<>(() -> {
            DorisRuntimeException error = assertThrows(DorisRuntimeException.class, writer::drain);
            assertTrue(error.getCause() instanceof InterruptedException);
            return Thread.currentThread().isInterrupted();
        });
        Thread waiter = new Thread(drain, "test-doris-drain");
        waiter.start();
        try {
            assertTrue(received.await(8, TimeUnit.SECONDS));
            waiter.interrupt();
            assertTrue(drain.get(5, TimeUnit.SECONDS));
            assertTrue(confirmed.isEmpty());
        } finally {
            writer.close();
            release.countDown();
            waiter.join(5000);
        }
    }

    @Test
    void failedAdmissionCannotBeAcknowledgedByLaterControl() {
        IllegalStateException rejected = new IllegalStateException("admission rejected");
        assertSame(rejected, assertThrows(IllegalStateException.class, () ->
                writer.accept(Collections.singletonList(row(1, null)), table, result -> {
                    throw rejected;
                })));
        assertThrows(DorisRuntimeException.class, () -> writer.control(position(1)));
        assertTrue(confirmed.isEmpty());
    }

    @Test
    void controlOnlyWindowCanAdvanceAfterDataIsDrained() throws Throwable {
        config.setUniqueKeyType(DorisTableType.Aggregate.name());
        submit(table, row(1, null), row(2, "b"));
        writer.drain();
        assertEquals(Collections.singletonList(2), sizes);
        assertTrue(confirmed.isEmpty());
        writer.control(position(2));
        writer.drain();
        assertEquals(Collections.singletonList(2L), new ArrayList<>(confirmed));
        assertEquals(1, sizes.size());
    }

    @Test
    void closeCancelsPendingWorkAndRejectsNewPositions() throws Throwable {
        submit(table, row(1, null));
        FileChannel file = pendingChannel();
        writer.control(position(1));
        writer.close();
        assertFalse(file.isOpen());
        assertThrows(IllegalStateException.class, () -> writer.control(position(2)));
        assertTrue(sizes.isEmpty());
        assertTrue(confirmed.isEmpty());
    }
}
