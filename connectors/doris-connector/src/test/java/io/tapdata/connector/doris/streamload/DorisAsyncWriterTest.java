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
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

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
        DorisJdbcContext jdbc = mock(DorisJdbcContext.class);
        when(jdbc.getConfig()).thenReturn(config);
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
            int rows = json.readTree(request.getRequestBody()).size();
            sizes.add(rows);
            arrivals.add(request.getRequestURI().getPath());
            received.countDown();
            if (block && !release.await(20, TimeUnit.SECONDS)) return;
            String result = "{\"Status\":\"Success\",\"NumberTotalRows\":" + rows
                    + ",\"NumberLoadedRows\":" + (reject ? 0 : rows)
                    + ",\"NumberFilteredRows\":0,\"NumberUnselectedRows\":0}";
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
    void rowLimitCombinesCallsAndCapsConcurrentTableUploads() throws Throwable {
        config.setWriteByteBufferCapacity(10240);
        configure(new DataMap().kv("asyncBatchRows", 100).kv("asyncUploadConcurrency", 2)
                .kv("asyncFlushIntervalMs", 10000));
        block = true;
        for (int i = 0; i < 98; i++) submit(table, row(100 + i, null));
        submit(table("payments"), row(2, null));
        writer.control(position(2));
        assertTrue(sizes.isEmpty());
        submit(table("items"), row(3, null));
        assertNotNull(arrivals.poll(5, TimeUnit.SECONDS));
        assertNotNull(arrivals.poll(5, TimeUnit.SECONDS));
        assertNull(arrivals.poll(500, TimeUnit.MILLISECONDS));
        assertTrue(confirmed.isEmpty());
        release.countDown();
        writer.drain();
        assertEquals(3, sizes.size());
        assertTrue(sizes.contains(98));
        assertEquals(2L, confirmed.poll());
    }

    @Test
    void byteLimitSplitsBeforeSecondHalfMiBRowEvenWithLargeTableBuffer() throws Throwable {
        config.setWriteByteBufferCapacity(10240);
        configure(new DataMap().kv("asyncBatchSizeMiB", 1).kv("asyncFlushIntervalMs", 10000));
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
        configure(new DataMap().kv("asyncFlushIntervalMs", 1000));
        submit(table, row(1, null));
        writer.control(position(1));
        assertEquals(1L, confirmed.poll(3, TimeUnit.SECONDS));
        assertEquals(Collections.singletonList(1), sizes);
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
        assertEquals(Arrays.asList(2, 1, 1, 1), sizes);
        assertEquals(Collections.singletonList(5L), new ArrayList<>(confirmed));
    }

    @Test
    void timerAcceptsNextWindowButCannotConfirmPastBlockedUpload() throws Throwable {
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
    void incompleteImportPreventsAllLaterAcknowledgements() throws Throwable {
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
        writer.control(position(1));
        writer.close();
        assertThrows(IllegalStateException.class, () -> writer.control(position(2)));
        assertTrue(sizes.isEmpty());
        assertTrue(confirmed.isEmpty());
    }
}
