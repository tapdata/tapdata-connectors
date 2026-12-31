package io.tapdata.connector.paimon.service;

import org.apache.flink.client.deployment.executors.LocalExecutor;
import org.apache.flink.client.deployment.executors.LocalExecutorFactory;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.core.execution.PipelineExecutor;
import org.apache.flink.core.execution.PipelineExecutorFactory;
import org.apache.flink.core.execution.PipelineExecutorServiceLoader;
import org.apache.flink.runtime.dispatcher.ExecutionGraphInfoStore;
import org.apache.flink.runtime.entrypoint.component.DispatcherResourceManagerComponentFactory;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.runtime.state.TaskExecutorFileMergingManager;
import org.apache.flink.runtime.taskexecutor.TaskExecutor;
import org.apache.flink.runtime.taskexecutor.TaskManagerServices;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.concurrent.FutureUtils;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

/** Owns only the local cluster created by this query. No process-wide executor registration. */
final class PaimonFlinkQueryRuntime extends LocalExecutorFactory implements PipelineExecutorServiceLoader {
    private final boolean standalone;
    private volatile QueryCluster cluster;

    PaimonFlinkQueryRuntime(boolean standalone) {
        this.standalone = standalone;
    }

    StreamExecutionEnvironment environment(Configuration configuration) {
        if (!StreamExecutionEnvironment.areExplicitEnvironmentsAllowed()) {
            throw new IllegalStateException("Local Flink environments are disabled");
        }
        // Match LocalStreamEnvironment, supplying our factory only to this environment.
        Configuration local = new Configuration(configuration);
        local.set(DeploymentOptions.TARGET, getName());
        local.set(DeploymentOptions.ATTACHED, true);
        return new StreamExecutionEnvironment(this, local, getClass().getClassLoader());
    }

    @Override
    public PipelineExecutorFactory getExecutorFactory(Configuration configuration) {
        if (!isCompatibleWith(configuration)) throw new IllegalStateException("Expected a local Flink query");
        return this;
    }

    @Override
    public Stream<String> getExecutorNames() {
        return Stream.of(getName());
    }

    @Override
    public PipelineExecutor getExecutor(Configuration configuration) {
        return LocalExecutor.createWithFactory(configuration, this::createCluster);
    }

    QueryCluster createCluster(MiniClusterConfiguration configuration) {
        if (configuration.getNumTaskManagers() != 1 || cluster != null) {
            throw new IllegalStateException("Expected one local query cluster with one TaskManager");
        }
        if (standalone) return new StandaloneCluster(configuration);
        // Capture before start/submit: a failed submission may never return a JobClient.
        cluster = new QueryCluster(configuration);
        return cluster;
    }

    void release(PaimonQueryHandle handle) {
        QueryCluster current = cluster;
        if (current == null) return;
        cluster = null;
        // JobClient requests shutdown asynchronously. Only the query worker waits here.
        handle.closeResource(() -> current.closeAsync().join());
        ExecutionGraphInfoStore store = current.store;
        TaskExecutorFileMergingManager manager = current.manager;
        current.store = null;
        current.manager = null;
        // Register failures independently so that one failure cannot skip the other cleanup.
        if (store != null) handle.closeResource(store::close);
        if (manager != null) handle.closeResource(manager::shutdown);
    }

    /** Resolve the Flink 1.19.2 resource accessors and shutdown signatures before allocating a cluster. */
    static class QueryCluster extends MiniCluster {
        private static final Field LOCK = field(MiniCluster.class, "lock", Object.class);
        private static final Field RPC = field(MiniCluster.class, "commonRpcService", RpcService.class);
        private static final Field TASKS = field(MiniCluster.class, "taskManagers", List.class);
        private static final Field SERVICES = field(TaskExecutor.class, "taskExecutorServices", TaskManagerServices.class);
        private static final Method COMPONENTS = method("shutDownResourceManagerComponents", CompletableFuture.class);
        private static final Method METRICS = method("closeMetricSystem", CompletableFuture.class);
        private static final Method RPC_SERVICES = method("terminateRpcServices", CompletableFuture.class);
        private static final Method CLUSTER_SERVICES = method("terminateMiniClusterServices", void.class, boolean.class);
        private static final Method EXECUTORS = method("terminateExecutors", CompletableFuture.class, long.class);
        private static final Method DIRECTORIES = method("deleteDirectories", void.class);

        private volatile CompletableFuture<Void> failedStartCleanup;
        volatile ExecutionGraphInfoStore store;
        volatile TaskExecutorFileMergingManager manager;

        QueryCluster(MiniClusterConfiguration configuration) {
            super(configuration);
        }

        private static Field field(Class<?> owner, String name, Class<?> expected) {
            try {
                Field field = owner.getDeclaredField(name);
                if (field.getType() != expected || Modifier.isStatic(field.getModifiers())) {
                    throw new IllegalStateException("Unexpected field: " + field);
                }
                field.setAccessible(true);
                return field;
            } catch (ReflectiveOperationException | RuntimeException error) {
                throw new IllegalStateException("Incompatible Flink runtime: " + owner.getName() + "." + name, error);
            }
        }

        private static Method method(String name, Class<?> result, Class<?>... parameters) {
            try {
                Method method = MiniCluster.class.getDeclaredMethod(name, parameters);
                if (method.getReturnType() != result || Modifier.isStatic(method.getModifiers())) {
                    throw new IllegalStateException("Unexpected method: " + method);
                }
                method.setAccessible(true);
                return method;
            } catch (ReflectiveOperationException | RuntimeException error) {
                throw new IllegalStateException("Incompatible Flink runtime: MiniCluster." + name, error);
            }
        }

        @Override
        public void start() throws Exception {
            try {
                super.start();
            } catch (Exception failure) {
                // Flink 1.19.2 calls close() while holding its lock, before setting running.
                // Its initial termination future is already complete. Start rollback outside that lock.
                if (!isRunning()) {
                    try {
                        failedStartCleanup = rollbackStart();
                    } catch (Exception error) {
                        failedStartCleanup = FutureUtils.completedExceptionally(error);
                    }
                }
                throw failure;
            }
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            CompletableFuture<Void> rollback = failedStartCleanup;
            return rollback == null ? super.closeAsync() : rollback;
        }

        private CompletableFuture<Void> rollbackStart() throws IllegalAccessException {
            List<CompletableFuture<Void>> components = new ArrayList<>();
            synchronized (LOCK.get(this)) {
                // The local cluster creates its shared RPC service before Blob and TaskManagers.
                if (RPC.get(this) == null) return super.closeAsync();
                List<?> tasks = (List<?>) TASKS.get(this);
                for (int i = 0; i < tasks.size(); i++) {
                    try {
                        components.add(terminateTaskManager(i));
                    } catch (RuntimeException error) {
                        components.add(FutureUtils.completedExceptionally(error));
                    }
                }
                components.add(invokeClose(COMPONENTS));
            }
            // Mirror MiniCluster.closeInternal. Always attempt the remaining stages on failure.
            CompletableFuture<Void> end = FutureUtils.completeAll(components);
            end = FutureUtils.composeAfterwards(end, () -> invokeClose(METRICS));
            end = FutureUtils.composeAfterwards(end, () -> invokeClose(RPC_SERVICES));
            end = FutureUtils.composeAfterwards(end, () -> invokeClose(CLUSTER_SERVICES, true));
            end = FutureUtils.composeAfterwards(end, this::stopExecutors);
            return FutureUtils.composeAfterwards(end, () -> invokeClose(DIRECTORIES));
        }

        private CompletableFuture<Void> stopExecutors() {
            try {
                return invokeClose(EXECUTORS, getConfiguration().get(ClusterOptions.CLUSTER_SERVICES_SHUTDOWN_TIMEOUT));
            } catch (RuntimeException error) {
                return FutureUtils.completedExceptionally(error);
            }
        }

        // composeAfterwards expects a future even when a shutdown step fails synchronously.
        @SuppressWarnings("unchecked")
        private CompletableFuture<Void> invokeClose(Method method, Object... args) {
            try {
                Object result = method.invoke(this, args);
                return method.getReturnType() == void.class ? CompletableFuture.completedFuture(null)
                        : (CompletableFuture<Void>) Objects.requireNonNull(result, method.getName());
            } catch (InvocationTargetException error) {
                return FutureUtils.completedExceptionally(error.getCause());
            } catch (IllegalAccessException | RuntimeException error) {
                return FutureUtils.completedExceptionally(error);
            }
        }

        @Override
        public void startTaskManager() throws Exception {
            super.startTaskManager();
            List<?> tasks = (List<?>) TASKS.get(this);
            if (tasks.size() != 1) throw new IllegalStateException("Expected one query TaskManager");
            TaskManagerServices services = (TaskManagerServices) SERVICES.get(tasks.get(0));
            manager = services.getTaskManagerFileMergingManager();
        }

        @Override
        protected DispatcherResourceManagerComponentFactory createDispatcherResourceManagerComponentFactory() {
            DispatcherResourceManagerComponentFactory delegate = super.createDispatcherResourceManagerComponentFactory();
            return (config, id, io, rpc, ha, blob, heartbeat, tokens, metrics, archive, retriever, enrichers, fatal) -> {
                store = archive;
                return delegate.create(config, id, io, rpc, ha, blob, heartbeat, tokens, metrics,
                        archive, retriever, enrichers, fatal);
            };
        }
    }

    /** A standalone table environment can run several jobs without a PaimonQueryHandle. */
    private static final class StandaloneCluster extends QueryCluster {
        private final Object cleanupLock = new Object();
        private volatile Thread startingThread;
        private CompletableFuture<Void> cleanup;

        StandaloneCluster(MiniClusterConfiguration configuration) {
            super(configuration);
        }

        @Override
        public void start() throws Exception {
            try {
                startingThread = Thread.currentThread();
                try {
                    super.start();
                } finally {
                    startingThread = null;
                }
            } catch (Exception failure) {
                // No query worker owns a standalone cluster if submission never returns a client.
                if (!isRunning()) closeAsync().whenComplete((ignored, error) -> {
                    if (error != null && error != failure) failure.addSuppressed(error);
                });
                throw failure;
            }
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            CompletableFuture<Void> end = super.closeAsync();
            if (Thread.currentThread() == startingThread) return end; // reentrant close from MiniCluster.start()
            synchronized (cleanupLock) {
                if (cleanup == null) {
                    CompletableFuture<Void> closed = FutureUtils.runAfterwards(end, () -> {
                        if (store != null) store.close();
                        store = null;
                    });
                    cleanup = FutureUtils.runAfterwards(closed, () -> {
                        if (manager != null) manager.shutdown();
                        manager = null;
                    });
                }
                return cleanup;
            }
        }
    }
}
