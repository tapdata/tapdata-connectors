package io.tapdata.connector.paimon.service;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.runtime.dispatcher.ExecutionGraphInfoStore;
import org.apache.flink.runtime.dispatcher.MemoryExecutionGraphInfoStore;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.state.TaskExecutorFileMergingManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaimonFlinkQueryLifecycleIT {
    private static final String STORE = "MemoryExecutionGraphInfoStore shutdown hook";
    private static final String MANAGER = "TaskExecutorFileMergingManager shutdown hook";
    private static final Set<String> CLUSTER_HOOKS = Set.of(
            STORE, MANAGER, "BlobServer shutdown hook", "PermanentBlobCache shutdown hook",
            "TransientBlobCache shutdown hook", "FileCache shutdown hook", "IOManagerAsync shutdown hook",
            "FileChannelManagerImpl-io shutdown hook", "FileChannelManagerImpl-netty-shuffle shutdown hook",
            "TaskExecutorLocalStateStoresManager shutdown hook",
            "TaskExecutorStateChangelogStoragesManager shutdown hook");
    private static final String COUNT = "SELECT COUNT(1) FROM orders";
    private static final String DETAIL = "SELECT id FROM orders WHERE p IN (0,1)";

    @TempDir Path temp;
    private final PaimonFlinkQueryExecutor executor = new PaimonFlinkQueryExecutor();
    private final PaimonStopResources resources = new PaimonStopResources();
    private final PaimonStopController controller = new PaimonStopController("lifecycle", 180, 120, 30);

    // Serial ITs start without a live query. A preceding failure may return before its worker exits.
    static Set<Thread> hooks() throws Exception {
        return awaitHooks(Set.of());
    }

    // Read-only diagnostic in the test JVM. The connector must never enumerate JVM hooks.
    private static Set<Thread> queryHooks() throws ReflectiveOperationException {
        return hooks(Set.of(STORE, MANAGER));
    }

    private static Set<Thread> hooks(Set<String> names) throws ReflectiveOperationException {
        Class<?> registry = Class.forName("java.lang.ApplicationShutdownHooks");
        Field field = registry.getDeclaredField("hooks");
        field.setAccessible(true);
        Set<Thread> result = new HashSet<>();
        synchronized (registry) {
            for (Object key : ((Map<?, ?>) field.get(null)).keySet()) {
                Thread hook = (Thread) key;
                if (names.contains(hook.getName())) result.add(hook);
            }
        }
        return result;
    }

    static Set<Thread> awaitHooks(Set<Thread> before) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        Set<Thread> current = queryHooks();
        while (!current.equals(before) && System.nanoTime() < deadline) {
            Thread.sleep(20);
            current = queryHooks();
        }
        assertEquals(before, current, "only this query's hooks should be removed");
        return current;
    }

    private Object execute(String sql, Map<String, Object> params, Consumer<Object> consumer) throws Exception {
        return executor.execute(sql, "sample", () -> PaimonFlinkQueryIT.context(temp),
                new PaimonQueryLimits(params), consumer, consumer == null ? 0 : 400, resources, controller);
    }

    @Test
    void repeatedRestStartupFailureLeavesNoHooksAndPreservesLivePeer() throws Exception {
        Set<Thread> before = hooks(CLUSTER_HOOKS);
        PaimonFlinkQueryRuntime peer = new PaimonFlinkQueryRuntime(false);
        PaimonQueryHandle peerHandle = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null);
        PaimonFlinkQueryRuntime.QueryCluster live = peer.createCluster(clusterConfig(temp.resolve("peer")));
        try {
            live.start();
            Set<Thread> held = hooks(CLUSTER_HOOKS);
            assertEquals(before.size() + CLUSTER_HOOKS.size(), held.size());
            Path invalid = Files.createFile(temp.resolve("not-a-directory"));
            for (int i = 0; i < 3; i++) {
                PaimonFlinkQueryRuntime runtime = new PaimonFlinkQueryRuntime(false);
                PaimonFlinkQueryRuntime.QueryCluster failed = runtime.createCluster(clusterConfig(invalid));
                PaimonQueryHandle handle = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null);
                try {
                    Exception cause = assertThrows(Exception.class, failed::start);
                    assertUploadError(cause);
                    handle.fail(cause);
                    CompletableFuture<Void> end = failed.closeAsync();
                    assertSame(end, failed.closeAsync());
                    end.get(15, TimeUnit.SECONDS);
                    assertSame(cause, assertThrows(Exception.class, handle::receive));
                } finally {
                    runtime.release(handle);
                    handle.finish();
                }
                assertTrue(live.isRunning());
                assertEquals(held, hooks(CLUSTER_HOOKS));
            }
        } finally {
            peer.release(peerHandle);
            peerHandle.finish();
        }
        assertEquals(before, hooks(CLUSTER_HOOKS));
        PaimonFlinkQueryIT.seed(temp);
        assertEquals(2005L, execute(COUNT, Map.of(), null));
        assertEquals(before, hooks(CLUSTER_HOOKS));
    }

    private MiniClusterConfiguration clusterConfig(Path upload) {
        Configuration config = new Configuration();
        config.set(WebOptions.UPLOAD_DIR, upload.toString());
        config.setString("io.tmp.dirs", temp.toString());
        config.setString("rest.bind-address", "127.0.0.1");
        config.setString("taskmanager.memory.network.min", "32m");
        config.setString("taskmanager.memory.network.max", "32m");
        return new MiniClusterConfiguration.Builder().setConfiguration(config).withRandomPorts()
                .setCommonBindAddress("127.0.0.1").build();
    }

    private static void assertUploadError(Exception error) {
        Throwable cause = error;
        while (cause.getCause() != null) cause = cause.getCause();
        assertTrue(cause instanceof IOException && cause.getMessage().contains("not-a-directory"), error::toString);
    }

    @Test
    void standaloneFailureCleansUpWithoutAJobClientOrCallerClose() throws Exception {
        Set<Thread> before = hooks(CLUSTER_HOOKS);
        PaimonFlinkQueryRuntime runtime = new PaimonFlinkQueryRuntime(true);
        Path invalid = Files.createFile(temp.resolve("not-a-directory"));
        PaimonFlinkQueryRuntime.QueryCluster failed = runtime.createCluster(clusterConfig(invalid));
        assertUploadError(assertThrows(Exception.class, failed::start));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!hooks(CLUSTER_HOOKS).equals(before) && System.nanoTime() < deadline) Thread.sleep(20);
        assertEquals(before, hooks(CLUSTER_HOOKS));
        failed.closeAsync().get(15, TimeUnit.SECONDS);
        PaimonFlinkQueryRuntime.QueryCluster next = runtime.createCluster(clusterConfig(temp.resolve("valid")));
        try {
            next.start();
            assertTrue(next.isRunning());
        } finally {
            next.closeAsync().get(15, TimeUnit.SECONDS);
        }
        assertEquals(before, hooks(CLUSTER_HOOKS));
    }

    @Test
    void failureBeforeTaskManagerRollsBackBlobServices() throws Exception {
        Set<Thread> before = hooks(CLUSTER_HOOKS);
        IOException failure = new IOException("before TaskManager");
        PaimonFlinkQueryRuntime.QueryCluster cluster =
                new PaimonFlinkQueryRuntime.QueryCluster(clusterConfig(temp)) {
                    @Override
                    public void startTaskManager() throws Exception {
                        assertEquals(before.size() + 3, hooks(CLUSTER_HOOKS).size());
                        throw failure;
                    }
                };
        assertSame(failure, assertThrows(IOException.class, cluster::start));
        cluster.closeAsync().get(15, TimeUnit.SECONDS);
        assertEquals(before, hooks(CLUSTER_HOOKS));
    }

    @Test
    void delayedTaskManagerFailureStillClosesRemainingServicesExactlyOnce() throws Exception {
        Set<Thread> before = hooks(CLUSTER_HOOKS);
        CompletableFuture<Void> gate = new CompletableFuture<>();
        IOException startup = new IOException("after TaskManager");
        IOException shutdown = new IOException("TaskManager shutdown");
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        PaimonFlinkQueryRuntime.QueryCluster cluster =
                new PaimonFlinkQueryRuntime.QueryCluster(clusterConfig(temp)) {
                    @Override
                    public void startTaskManager() throws Exception {
                        super.startTaskManager();
                        throw startup;
                    }

                    @Override
                    public CompletableFuture<Void> terminateTaskManager(int index) {
                        calls.incrementAndGet();
                        return super.terminateTaskManager(index).thenCompose(ignored -> gate);
                    }
                };
        try {
            assertSame(startup, assertThrows(IOException.class, cluster::start));
            CompletableFuture<Void> end = cluster.closeAsync();
            assertFalse(end.isDone());
            assertSame(end, cluster.closeAsync());
            gate.completeExceptionally(shutdown);
            ExecutionException error = assertThrows(ExecutionException.class, () -> end.get(15, TimeUnit.SECONDS));
            assertSame(shutdown, error.getCause());
            assertSame(end, cluster.closeAsync());
            assertEquals(1, calls.get());
            // A direct cluster has no handle to perform the final J07-A manager shutdown.
            assertEquals(before.size() + 1, hooks(CLUSTER_HOOKS).size());
        } finally {
            gate.complete(null);
            if (cluster.manager != null) cluster.manager.shutdown();
        }
        assertEquals(before, hooks(CLUSTER_HOOKS));
    }

    @Test
    void incompatibleFlinkShutdownSignaturesAreRejectedBeforeStartup() throws Exception {
        Method lookup = PaimonFlinkQueryRuntime.QueryCluster.class.getDeclaredMethod(
                "method", String.class, Class.class, Class[].class);
        lookup.setAccessible(true);
        for (String name : List.of("missingShutdown", "closeMetricSystem", "terminateExecutors")) {
            // Missing method, wrong return type, and wrong parameter list, respectively.
            Class<?> result = name.equals("closeMetricSystem") ? void.class : CompletableFuture.class;
            InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                    () -> lookup.invoke(null, name, result, new Class<?>[0]));
            assertTrue(thrown.getCause() instanceof IllegalStateException);
            assertTrue(thrown.getCause().getMessage().contains("MiniCluster." + name));
        }
    }

    @Test
    void partialStartupReleasesOnlyTheHandedOffManagerEvenWithoutAJobClient() throws Exception {
        Set<Thread> before = hooks();
        PaimonFlinkQueryRuntime runtime = new PaimonFlinkQueryRuntime(false);
        PaimonQueryHandle handle = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null);
        assertThrows(IllegalStateException.class, () -> runtime.createCluster(
                new MiniClusterConfiguration.Builder().setNumTaskManagers(2).build()));
        PaimonFlinkQueryRuntime.QueryCluster cluster = runtime.createCluster(new MiniClusterConfiguration.Builder().build());
        // Simulate a startup failure between TaskManager and dispatcher creation.
        cluster.manager = new TaskExecutorFileMergingManager();
        try {
            assertEquals(before.size() + 1, queryHooks().size());
            handle.fail(new IllegalStateException("startup failed"));
            runtime.release(handle);
            runtime.release(handle);
            assertNull(cluster.manager);
            assertEquals(before, queryHooks());
        } finally {
            handle.finish();
            if (cluster.manager != null) cluster.manager.shutdown();
        }
    }

    @Test
    void cancellationDoesNotReleaseHooksUntilClusterShutdownCompletes() throws Exception {
        Set<Thread> before = hooks();
        PaimonFlinkQueryRuntime runtime = new PaimonFlinkQueryRuntime(false);
        PaimonQueryHandle handle = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null);
        PaimonStopResources.Scope scope = resources.scope("pending shutdown", controller);
        scope.reserve("query").bind(handle);
        CompletableFuture<Void> gate = new CompletableFuture<>();
        CountDownLatch closing = new CountDownLatch(1);
        try (MockedConstruction<PaimonFlinkQueryRuntime.QueryCluster> ignored =
                     mockConstruction(PaimonFlinkQueryRuntime.QueryCluster.class)) {
            PaimonFlinkQueryRuntime.QueryCluster cluster = runtime.createCluster(new MiniClusterConfiguration.Builder().build());
            when(cluster.closeAsync()).thenAnswer(invocation -> {
                closing.countDown();
                return gate;
            });
            cluster.store = new MemoryExecutionGraphInfoStore();
            cluster.manager = new TaskExecutorFileMergingManager();
            CompletableFuture<Void> worker = CompletableFuture.runAsync(() -> {
                runtime.release(handle);
                handle.release(scope);
                handle.finish();
            });
            try {
                assertTrue(closing.await(5, TimeUnit.SECONDS));
                handle.cancel();
                assertThrows(CancellationException.class, handle::receive);
                assertFalse(worker.isDone());
                assertFalse(resources.isEmpty());
                assertEquals(before.size() + 2, queryHooks().size());
            } finally {
                gate.complete(null);
                worker.get(5, TimeUnit.SECONDS);
            }
            runtime.release(handle);
            verify(cluster, times(1)).closeAsync();
            assertEquals(before, queryHooks());
            assertTrue(resources.isEmpty());
        }
    }

    @Test
    void shutdownErrorsKeepFirstCauseAndRetryOnlyFailedResources() throws Exception {
        PaimonFlinkQueryRuntime runtime = new PaimonFlinkQueryRuntime(false);
        PaimonQueryHandle handle = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null);
        PaimonStopResources.Scope scope = resources.scope("shutdown failure", controller);
        scope.reserve("query").bind(handle);
        try (MockedConstruction<PaimonFlinkQueryRuntime.QueryCluster> ignored =
                     mockConstruction(PaimonFlinkQueryRuntime.QueryCluster.class)) {
            PaimonFlinkQueryRuntime.QueryCluster cluster = runtime.createCluster(new MiniClusterConfiguration.Builder().build());
            IOException shutdown = new IOException("shutdown");
            when(cluster.closeAsync()).thenReturn(CompletableFuture.failedFuture(shutdown))
                    .thenReturn(CompletableFuture.completedFuture(null));
            ExecutionGraphInfoStore store = mock(ExecutionGraphInfoStore.class);
            IOException close = new IOException("store");
            doThrow(close).doNothing().when(store).close();
            TaskExecutorFileMergingManager manager = mock(TaskExecutorFileMergingManager.class);
            cluster.store = store;
            cluster.manager = manager;
            IllegalArgumentException first = new IllegalArgumentException("submission failed");
            handle.fail(first);
            runtime.release(handle);
            handle.release(scope);
            assertSame(first, assertThrows(IllegalArgumentException.class, handle::receive));
            assertSame(shutdown, first.getSuppressed()[0].getCause());
            assertSame(close, first.getSuppressed()[1]);
            assertNull(cluster.store);
            assertNull(cluster.manager);
            assertFalse(resources.isEmpty());
            verify(manager).shutdown();
            resources.recoverExcept(null);
            assertTrue(resources.isEmpty());
            verify(cluster, times(2)).closeAsync();
            verify(store, times(2)).close();
            verifyNoMoreInteractions(manager);
        } finally {
            handle.finish();
        }
    }

    @Test
    void sequentialJobsReleaseBothHooksWithoutClosingTheService() throws Exception {
        PaimonFlinkQueryIT.seed(temp);
        Thread unrelated = new Thread(() -> {}, STORE);
        Runtime.getRuntime().addShutdownHook(unrelated);
        try {
            Set<Thread> before = queryHooks();
            assertThrows(IllegalArgumentException.class, () -> execute("DELETE FROM orders", Map.of(), null));
            awaitHooks(before);
            for (int i = 0; i < 3; i++) {
                assertEquals(2005L, execute(COUNT, Map.of(), null));
                assertEquals(before, queryHooks());
            }
            assertTrue(resources.isEmpty());
        } finally {
            assertTrue(Runtime.getRuntime().removeShutdownHook(unrelated));
        }
    }

    @Test
    void failedJobAndFailedCallbackReleaseHooksAndPreserveTheCause() throws Exception {
        PaimonFlinkQueryIT.seed(temp);
        Set<Thread> before = hooks();
        IllegalStateException limit = assertThrows(IllegalStateException.class, () ->
                execute("SELECT SUM(id) FROM orders WHERE p=0", Map.of("maxScanRows", 10), null));
        assertTrue(limit.getMessage().contains("maxScanRows=10"));
        awaitHooks(before);
        RuntimeException failure = new RuntimeException("failed callback");
        assertSame(failure, assertThrows(RuntimeException.class, () ->
                execute(DETAIL, Map.of(), batch -> { throw failure; })));
        awaitHooks(before);
        assertEquals(2005L, execute(COUNT, Map.of(), null));
        assertEquals(before, queryHooks());
    }

    @Test
    void cancellingOneQueryPreservesTheOtherQueriesHooksAndBatches() throws Exception {
        PaimonFlinkQueryIT.seed(temp);
        Set<Thread> before = hooks();
        CountDownLatch firstBatch = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CompletableFuture<List<Integer>> peer = CompletableFuture.supplyAsync(() -> {
            List<Integer> sizes = new ArrayList<>();
            try {
                execute(DETAIL, Map.of(), batch -> {
                    sizes.add(((List<?>) batch).size());
                    firstBatch.countDown();
                    try {
                        assertTrue(resume.await(45, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                });
            } catch (Exception e) {
                throw new java.util.concurrent.CompletionException(e);
            }
            return sizes;
        });
        try {
            assertTrue(firstBatch.await(30, TimeUnit.SECONDS));
            Set<Thread> held = queryHooks();
            assertEquals(before.size() + 2, held.size());
            AtomicReference<Runnable> cancel = new AtomicReference<>();
            assertThrows(CancellationException.class, () -> execute(DETAIL,
                    Map.of("inspectRegisterCancel", (Consumer<Runnable>) cancel::set), batch -> cancel.get().run()));
            awaitHooks(held);
        } finally {
            resume.countDown();
            assertEquals(List.of(400, 400, 400, 400, 400, 5), peer.get(20, TimeUnit.SECONDS));
        }
        assertEquals(before, queryHooks());
        assertTrue(resources.isEmpty());
    }
}
