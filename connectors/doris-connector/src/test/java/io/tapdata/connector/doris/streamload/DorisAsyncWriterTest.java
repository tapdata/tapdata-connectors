package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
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

@Timeout(35)
class DorisAsyncWriterTest {
    private final ObjectMapper json = new ObjectMapper();
    private final List<Integer> sizes = new CopyOnWriteArrayList<>();
    private final BlockingQueue<Long> confirmed = new LinkedBlockingQueue<>();
    private final CountDownLatch received = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final TapTable table = table("orders");
    private final DorisConfig config = new DorisConfig();
    private final ExecutorService handlers = Executors.newFixedThreadPool(3);
    private final BlockingQueue<String> arrivals = new LinkedBlockingQueue<>();
    private HttpServer server;
    private DorisAsyncWriter writer;
    private volatile boolean block;
    private volatile boolean reject;
    private volatile boolean rejectFirstVersion;
    private volatile long beLimit;
    private volatile boolean ambiguous;
    private final List<Integer> loaded = new CopyOnWriteArrayList<>();
    private volatile boolean disconnect;
    private DorisJdbcContext jdbc;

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
        jdbc = mock(DorisJdbcContext.class);
        when(jdbc.getConfig()).thenReturn(config);
        configure(new DataMap());
    }

    private void configure(DataMap settings) {
        if (writer != null) writer.close();
        config.load(settings);
        TapConnectorContext node = mock(TapConnectorContext.class, RETURNS_DEEP_STUBS);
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
            com.fasterxml.jackson.databind.JsonNode data = json.readTree(request.getRequestBody());
            int rows = data.size();
            sizes.add(rows);
            if (disconnect) return;
            arrivals.add(request.getRequestURI().getPath());
            received.countDown();
            if (block && !release.await(20, TimeUnit.SECONDS)) return;
            String result = "{\"Status\":\"Success\",\"NumberTotalRows\":" + rows
                    + ",\"NumberLoadedRows\":" + (reject ? 0 : rows)
                    + ",\"NumberFilteredRows\":0,\"NumberUnselectedRows\":0}";
            if (rejectFirstVersion && sizes.size() == 1) {
                result = "{\"Status\":\"Fail\",\"NumberLoadedRows\":0,\"Message\":\"[E-235]version count: 7, exceed limit: 6\"}";
            }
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
            byte[] bytes = result.getBytes(StandardCharsets.UTF_8);
            request.sendResponseHeaders(200, bytes.length);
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

    @Test
    void missingResponseDoesNotAdvanceOffset() throws Throwable {
        disconnect = true;
        submit(table, row(1, "x"));
        writer.control(position(1));
        assertThrows(DorisRuntimeException.class, writer::drain);
        assertEquals(Collections.singletonList(1), sizes);
        assertTrue(confirmed.isEmpty());
    }

    @Test
    void mixesFortyNineTablesAcrossCallsWithoutInventingOffsets() throws Throwable {
        List<TapTable> targets = new ArrayList<>();
        for (int i = 0; i < 49; i++) targets.add(table("orders_" + i));
        for (int i = 0; i < 10; i++) {
            for (TapTable target : targets) submit(target, row(i, "x"));
        }
        writer.drain();
        assertEquals(Collections.nCopies(49, 10), sizes);
        assertTrue(confirmed.isEmpty());
        writer.control(position(490));
        writer.drain();
        assertEquals(Collections.singletonList(490L), new ArrayList<>(confirmed));
    }

    private static final String UNIQUE_DDL = "CREATE TABLE `orders` (\n  `id` VARCHAR(36) NOT NULL,\n  `note` STRING NULL\n"
            + ") ENGINE=OLAP\nUNIQUE KEY(`id`)\nPROPERTIES (\n\"enable_unique_key_merge_on_write\" = \"true\"\n)";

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
    void retriesOnlyRejectedPartAndConfirmsOnce() throws Throwable {
        rejectFirstVersion = true;
        submit(table, row(1, "first"), row(2, null));
        writer.control(position(2));
        writer.drain();
        assertEquals(Arrays.asList(1, 1, 1), sizes);
        assertEquals(Collections.singletonList(2L), new ArrayList<>(confirmed));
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
    void mergesSeparatedShapesUntilKeyRepeatsAndRespectsPhysicalModel() throws Throwable {
        when(jdbc.showCreateTable("orders")).thenReturn(UNIQUE_DDL, UNIQUE_DDL.replace("UNIQUE", "DUPLICATE"));
        TapTable t = varcharTable();
        submit(t, textRow("a", true), textRow("b", false));
        submit(t, textRow("c", true), textRow("a", false), textRow("d", true));
        writer.drain();
        assertEquals(Arrays.asList(2, 1, 1, 1), sizes);
        sizes.clear();
        submit(t, textRow("a", true), textRow("b", false), textRow("c", true));
        writer.drain();
        assertEquals(Arrays.asList(1, 1, 1), sizes);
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
        assertEquals(Arrays.asList(2, 2, 1), sizes);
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
