package io.tapdata.connector.paimon.service;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalog;
import org.apache.paimon.flink.FlinkCatalogFactory;
import org.apache.paimon.flink.FlinkCatalogOptions;

import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Per-service registry. Query jobs never own the shared service catalog. */
final class PaimonFlinkQueryExecutor {
    private final Set<PaimonQueryHandle> active = new HashSet<>();
    private boolean stopping;

    Object execute(String sql, String database, PaimonStopController.CheckedSupplier<CatalogContext> context,
                   PaimonQueryLimits limits, Consumer<Object> consumer, int batchSize,
                   PaimonStopResources resources, PaimonStopController controller) throws Exception {
        return execute(sql, database, context, new PaimonQueryHandle(limits, consumer), batchSize, resources, controller);
    }

    Object execute(String sql, String database, PaimonStopController.CheckedSupplier<CatalogContext> context,
                   PaimonQueryHandle handle, int batchSize,
                   PaimonStopResources resources, PaimonStopController controller) throws Exception {
        PaimonStopResources.Scope scope;
        synchronized (this) {
            if (stopping) throw new CancellationException("Paimon service is stopping");
            scope = resources.scope("Flink query", controller);
            scope.reserve("query handle").bind(handle);
            active.add(handle);
        }
        try {
            handle.register();
            Thread worker = new Thread(() -> {
                try {
                    handle.configureLogContext();
                    run(sql, database, context, handle.limits, batchSize, handle);
                } catch (Throwable error) {
                    handle.fail(error);
                } finally {
                    handle.awaitTerminal();
                    complete(handle, scope);
                }
            }, "paimon-flink-query-" + handle.queryId);
            worker.setContextClassLoader(getClass().getClassLoader());
            worker.setDaemon(true);
            worker.start();
        } catch (Throwable e) {
            complete(handle, scope);
            throw e;
        }
        return handle.receive();
    }

    private synchronized void complete(PaimonQueryHandle handle, PaimonStopResources.Scope scope) {
        handle.release(scope);
        active.remove(handle);
        handle.finish();
        notifyAll();
    }

    void stop(PaimonStopController operation) throws InterruptedException {
        List<PaimonQueryHandle> running;
        synchronized (this) {
            stopping = true;
            running = new ArrayList<>(active);
        }
        running.forEach(PaimonQueryHandle::cancel);
        synchronized (this) {
            while (!active.isEmpty()) {
                long remaining = operation.remainingNanos();
                if (remaining <= 0) throw new IllegalStateException("Paimon queries still closing");
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
        }
    }

    private void run(String sql, String database, PaimonStopController.CheckedSupplier<CatalogContext> context,
                     PaimonQueryLimits original, int batchSize, PaimonQueryHandle handle) throws Exception {
        handle.check();
        PaimonFlinkSqlPlanner planner = new PaimonFlinkSqlPlanner(sql);
        handle.check();
        CatalogContext queryContext = context.get();
        // The Flink catalog constructor would otherwise create default.db before useDatabase().
        queryContext.options().set(FlinkCatalogOptions.DISABLE_CREATE_TABLE_IN_DEFAULT_DB, true);
        PaimonFlinkQueryRuntime owner = new PaimonFlinkQueryRuntime(false);
        FlinkCatalog catalog = FlinkCatalogFactory.createCatalog("tap_lake", queryContext, getClass().getClassLoader());
        try {
            StreamTableEnvironment tables = environment(owner);
            tables.registerCatalog("tap_lake", catalog);
            tables.useCatalog("tap_lake");
            tables.useDatabase(database);
            org.apache.paimon.table.Table source = catalog.catalog().getTable(Identifier.create(database, planner.table));
            PaimonFlinkSqlPlanner.Plan plan = planner.bind(source.rowType(), source.partitionKeys(), source.primaryKeys(), original.allowFullScan);
            PaimonQueryLimits limits = plan.legacy ? original.forLegacyQuery() : original;
            handle.check();
            Table input = tables.sqlQuery(plan.input);
            DataStream<Row> rows = tables.toDataStream(input);
            verifyForward(rows.getTransformation());
            DataStream<Row> checked = rows.transform("PaimonQueryLimits-" + UUID.randomUUID(), rows.getType(),
                    new PaimonQueryGuard(limits, plan, input.getResolvedSchema().getColumnNames())).setParallelism(1);
            Table view = tables.fromDataStream(checked, Schema.newBuilder()
                    .fromRowDataType(input.getResolvedSchema().toPhysicalRowDataType()).build());
            tables.createTemporaryView("checked_input", view);
            Table result = tables.sqlQuery(plan.output);
            PaimonQueryResultAdapter adapter = new PaimonQueryResultAdapter(plan, result.getResolvedSchema());
            handle.columns(adapter.columns());
            handle.check();
            TableResult job = result.execute();
            handle.bind(job.getJobClient().orElseThrow(() -> new IllegalStateException("Missing Flink job client")));
            CloseableIterator<Row> iterator = job.collect();
            try {
                adapter.collect(iterator, limits, handle, batchSize);
            } catch (Throwable error) {
                handle.fail(error);
            } finally {
                handle.closeResource(iterator::close);
            }
        } catch (Throwable error) {
            handle.fail(error);
        } finally {
            handle.awaitTerminal();
            owner.release(handle);
            handle.closeResource(catalog::close);
        }
    }

    private static void verifyForward(Transformation<?> node) {
        while (true) {
            if (node.getParallelism() != 1 || node instanceof PartitionTransformation || node.getInputs().size() > 1)
                throw new IllegalStateException("Paimon query requires a single forward input: " + node.getName());
            if (node.getInputs().isEmpty()) return;
            node = node.getInputs().get(0);
        }
    }

    static StreamTableEnvironment environment() {
        return environment(new PaimonFlinkQueryRuntime(true));
    }

    private static StreamTableEnvironment environment(PaimonFlinkQueryRuntime owner) {
        Configuration config = new Configuration();
        for (String key : Arrays.asList("jobmanager.bind-host", "jobmanager.rpc.address", "taskmanager.bind-host",
                "taskmanager.host", "rest.address", "rest.bind-address")) config.setString(key, "127.0.0.1");
        // With no classpath JobMaster deserializes through the system loader, outside the PDK plugin.
        // Keep all code in the existing plugin loader, including Paimon shared I/O workers.
        java.security.CodeSource source = PaimonFlinkQueryExecutor.class.getProtectionDomain().getCodeSource();
        java.net.URL location = source == null ? PaimonFlinkQueryExecutor.class.getResource("PaimonFlinkQueryExecutor.class")
                : source.getLocation();
        if (location == null) throw new IllegalStateException("Missing Paimon plugin location");
        config.set(org.apache.flink.configuration.PipelineOptions.CLASSPATHS, Collections.singletonList(location.toExternalForm()));
        config.setString("classloader.resolve-order", "parent-first");
        // Parquet caches its Zstd codec (and Hadoop Configuration) across jobs. The wrapper
        // otherwise rejects its next resource lookup after the first MiniCluster shuts down.
        // Only this embedded environment has this setting. No external user jars are accepted.
        config.setBoolean("classloader.check-leaked-classloader", false);
        config.setString("rest.port", "0");
        config.setString("rest.bind-port", "0");
        config.setString("blob.server.port", "0");
        config.setString("io.tmp.dirs", System.getProperty("java.io.tmpdir"));
        config.setString("restart-strategy.type", "none");
        config.setString("execution.runtime-mode", "BATCH");
        config.setString("parallelism.default", "1");
        config.setString("table.exec.resource.default-parallelism", "1");
        config.setString("table.local-time-zone", "UTC");
        config.setString("table.dynamic-table-options.enabled", "true");
        config.setString("taskmanager.memory.managed.size", "128m");
        config.setString("taskmanager.memory.network.min", "32m");
        config.setString("taskmanager.memory.network.max", "32m");
        StreamExecutionEnvironment env = owner.environment(config);
        env.setParallelism(1);
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        StreamTableEnvironment tables = StreamTableEnvironment.create(env, EnvironmentSettings.inBatchMode());
        tables.getConfig().addConfiguration(config);
        tables.createTemporarySystemFunction("tap_sum", new PaimonExactAggregate(false));
        tables.createTemporarySystemFunction("tap_avg", new PaimonExactAggregate(true));
        tables.createTemporarySystemFunction("tap_decimal_key", new PaimonExactAggregate.SortKey());
        tables.createTemporarySystemFunction("tap_float_key", new PaimonExactAggregate.FloatingKey());
        tables.createTemporarySystemFunction("tap_float_value", new PaimonExactAggregate.FloatingValue());
        tables.createTemporarySystemFunction("tap_binary_key", new PaimonExactAggregate.BinaryKey());
        tables.createTemporarySystemFunction("tap_binary_value", new PaimonExactAggregate.BinaryValue());
        return tables;
    }
}
