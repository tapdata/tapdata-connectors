package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.PaimonConnector;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.logger.Log;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaimonQueryThreadIT {
    private static final String WORKER = "paimon-flink-query-";
    private static final String DEADLINE = "paimon-query-deadline-";
    private static final String ELAPSED = "Paimon executeQuery elapsedMs={} queryId={}";
    private final ConnectorFunctions functions = new ConnectorFunctions();
    private final Map<TapConnectorContext, Queue<Thread>> bindings = new HashMap<>();
    private PaimonService service;

    @BeforeEach
    void setUp(@TempDir Path temp) throws Exception {
        PaimonFlinkQueryIT.seed(temp);
        PaimonConfig config = new PaimonConfig();
        config.setWarehouse(temp.toString());
        config.setDatabase("sample");
        config.setStorageType("local");
        config.setDiskTmpDir(Files.createDirectory(temp.resolve("spill")).toString());
        service = new PaimonService(config, mock(Log.class));
        service.init();
        PaimonConnector connector = new PaimonConnector();
        Field field = PaimonConnector.class.getDeclaredField("paimonService");
        field.setAccessible(true);
        field.set(connector, service);
        connector.registerCapabilities(functions, new TapCodecsRegistry());
    }

    @AfterEach
    void close() throws Exception {
        if (service != null) service.close();
    }

    @Test
    void concurrentCommandsSharingContextHaveDistinctThreadPairs() throws Exception {
        TapConnectorContext shared = context();
        runConcurrently(shared, shared, false);
        assertBindings(shared, 2);
    }

    @Test
    void concurrentCommandsOnOneServiceBindOnlyTheirOwnContext() throws Exception {
        TapConnectorContext first = context();
        TapConnectorContext second = context();
        runConcurrently(first, second, false);
        assertBindings(first, 1);
        assertBindings(second, 1);
    }

    @Test
    void cancellingOneCommandDoesNotCancelItsPeerInTheSameContext() throws Exception {
        TapConnectorContext shared = context();
        runConcurrently(shared, shared, true);
        assertBindings(shared, 2);
    }

    private TapConnectorContext context() {
        TapConnectorContext context = new TapConnectorContext(null, null, null, mock(Log.class));
        Queue<Thread> calls = new ConcurrentLinkedQueue<>();
        bindings.put(context, calls);
        context.setConfigContext(() -> calls.add(Thread.currentThread()));
        return context;
    }

    private void runConcurrently(TapConnectorContext first, TapConnectorContext second, boolean cancelFirst) throws Exception {
        // Keep both workers live until both callers have received their column callbacks.
        CyclicBarrier ready = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> a = pool.submit(() -> command(first, 11, ready, cancelFirst));
            Future<?> b = pool.submit(() -> command(second, 23, ready, false));
            a.get(100, TimeUnit.SECONDS);
            b.get(100, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    private void assertBindings(TapConnectorContext context, int count) throws Exception {
        Queue<Thread> calls = bindings.get(context);
        assertEquals(count * 2, calls.size());
        for (Thread thread : calls) {
            thread.join(5000);
            assertFalse(thread.isAlive(), thread.getName());
            assertTrue(thread.isDaemon());
            if (thread.getName().startsWith(DEADLINE)) assertNull(thread.getContextClassLoader());
            else assertSame(PaimonFlinkQueryExecutor.class.getClassLoader(), thread.getContextClassLoader());
        }
        ArgumentCaptor<String> ids = ArgumentCaptor.forClass(String.class);
        verify(context.getLog(), times(count)).info(eq(ELAPSED), anyLong(), ids.capture());
        assertEquals(count, new HashSet<>(ids.getAllValues()).size());
        for (String id : ids.getAllValues()) {
            assertTrue(id.matches(context.getId() + "-[0-9]+"), id);
            assertEquals(1, calls.stream().filter(t -> t.getName().equals(WORKER + id)).count());
            assertEquals(1, calls.stream().filter(t -> t.getName().equals(DEADLINE + id)).count());
        }
    }

    private void command(TapConnectorContext context, int count, CyclicBarrier ready, boolean cancel) {
        Thread caller = Thread.currentThread();
        AtomicReference<Runnable> cancelHook = new AtomicReference<>();
        Consumer<Object> columns = ignored -> {
            assertSame(caller, Thread.currentThread());
            try {
                ready.await(45, TimeUnit.SECONDS);
            } catch (Exception e) { throw new AssertionError(e); }
            if (cancel) cancelHook.get().run();
        };
        Map<String, Object> params = Map.of("sql", "SELECT COUNT(1) FROM orders WHERE id <= " + count,
                "inspectColumns", columns, "queryTimeoutSeconds", 90,
                "inspectRegisterCancel", (Consumer<Runnable>) cancelHook::set);
        List<ExecuteResult> results = new ArrayList<>();
        try {
            functions.getExecuteCommandFunction().execute(context,
                    TapExecuteCommand.create().command("executeQuery").params(params), result -> {
                        assertSame(caller, Thread.currentThread());
                        results.add(result);
                    });
        } catch (Throwable e) { throw new AssertionError(e); }
        assertEquals(1, results.size());
        if (cancel) {
            assertTrue(results.get(0).getError() instanceof CancellationException);
            assertNull(results.get(0).getResult());
            return;
        }
        if (results.get(0).getError() != null) throw new AssertionError(results.get(0).getError());
        assertEquals((long) count, results.get(0).getResult());
    }

    @Test
    void directQueriesWithoutContextKeepBothLegacyEntryPoints() throws Exception {
        Log log = mock(Log.class);
        String sql = "SELECT COUNT(1) FROM orders";
        assertEquals(2005L, service.executeQuery(sql, log));
        List<Object> batches = new ArrayList<>();
        service.executeQueryBatches(sql, Map.of("queryTimeoutSeconds", 90), log, batches::add, 100);
        assertEquals(List.of(2005L), batches);
        ArgumentCaptor<String> ids = ArgumentCaptor.forClass(String.class);
        verify(log, times(2)).info(eq(ELAPSED), anyLong(), ids.capture());
        assertEquals(2, new HashSet<>(ids.getAllValues()).size());
        for (String id : ids.getAllValues()) assertTrue(id.matches("[0-9]+"), id);
    }
}
