package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitOutcome;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.CommitUnit;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StopTest {

    @Test
    void cleanupSharesFinalCommitDeadlineEvenIfCloseIgnoresInterrupts() throws Exception {
        StopController controller = new StopController(1, null);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        long start = System.nanoTime();
        try {
            IcebergConnectorException failure = assertThrows(IcebergConnectorException.class,
                    () -> controller.executeStop(() -> Thread.sleep(600), null, null, () -> {
                        try {
                            release.await(3, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            release.await(3, TimeUnit.SECONDS);
                        } finally {
                            closed.countDown();
                        }
                    }));
            assertEquals(IcebergErrorCode.ICEBERG_STOP_FAILED, failure.getErrorCode());
            assertTrue(failure.getMessage().contains("timed out"));
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 1500);
        } finally {
            release.countDown();
        }
        assertTrue(closed.await(2, TimeUnit.SECONDS));
    }

    @Test
    void cleanupContinuesAfterFailureAndRedactsSuppressedErrors() {
        StopController controller = new StopController(2, null);
        List<String> calls = new ArrayList<>();
        IcebergConnectorException failure = assertThrows(IcebergConnectorException.class,
                () -> controller.executeStop(null,
                        () -> calls.add("writers"),
                        () -> {
                            calls.add("committer");
                            throw new IllegalStateException("password=fake-value");
                        },
                        () -> {
                            calls.add("catalog");
                            throw new IllegalStateException("token=fake-value");
                        }));
        assertEquals(List.of("committer", "writers", "catalog"), calls);
        assertEquals(1, failure.getCause().getSuppressed().length);
        assertFalse(failure.getCause().getMessage().contains("fake-value"));
        assertFalse(failure.getCause().getSuppressed()[0].getMessage().contains("fake-value"));
    }

    @Test
    void stopFlushesUncommittedDataConfirmsOffsetAndClosesCatalog(@TempDir Path tempDir)
            throws Exception {
        AtomicBoolean catalogClosed = new AtomicBoolean(false);
        CatalogHandle base = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        CatalogHandle trackedCatalog =
                new CatalogHandle(
                        base.catalog(),
                        base.namespaces(),
                        () -> {
                            catalogClosed.set(true);
                            base.close();
                        });

        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 1000, 600_000);
        TapTable tapTable = TestFixtures.simpleTapTable("orders");
        Table tbl = createV2Table(trackedCatalog, config, tapTable);

        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        List<Object> callbacks = new ArrayList<>();
        IcebergService service =
                new IcebergService(
                        config,
                        trackedCatalog,
                        stateStore,
                        new TableCommitter(new CommitPlanner(commitUser), commitUser),
                        new MicroBatchCoordinator(1000, 600_000),
                        callbacks::add,
                        null);

        // Buffer 2 CDC rows well below microBatchMaxRecords & commitIntervalMs
        service.writeRecords(
                null,
                List.of(
                        TestFixtures.cdcInsert("orders", Map.of("id", 1L, "name", "a"), "lane-1", "10", 100L),
                        TestFixtures.cdcInsert("orders", Map.of("id", 2L, "name", "b"), "lane-1", "11", 101L)),
                tapTable);

        // Before stop: still buffered, 0 rows committed, 0 callbacks
        assertEquals(0, TestFixtures.readAllRows(tbl).size());
        assertEquals(0, callbacks.size());

        // Stop must flush final commit, invoke offset callback, and close catalog handle
        service.stop();

        assertTrue(catalogClosed.get(), "CatalogHandle must be closed on stop()");
        assertEquals(2, callbacks.size(), "All reserved CDC offset callbacks must fire after final commit on stop()");
        assertEquals(2, TestFixtures.readAllRows(tbl).size(), "Buffered rows must be visible after stop()");

        // Subsequent writes after stop must be rejected
        assertThrows(
                IcebergConnectorException.class,
                () ->
                        service.writeRecords(
                                null,
                                List.of(
                                        TestFixtures.cdcInsert(
                                                "orders", Map.of("id", 3L, "name", "c"), "lane-1", "12", 102L)),
                                tapTable));
    }

    @Test
    void stopFailsWhenFinalCommitExceedsStopTimeoutSeconds(@TempDir Path tempDir) throws Exception {
        CountDownLatch catalogClosed = new CountDownLatch(1);
        CatalogHandle base = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        CatalogHandle trackedCatalog =
                new CatalogHandle(
                        base.catalog(),
                        base.namespaces(),
                        () -> {
                            catalogClosed.countDown();
                            base.close();
                        });

        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", tempDir.toUri().toString());
        conn.put("namespace", "db");
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("microBatchMaxRecords", 1000);
        node.put("commitIntervalMs", 600_000);
        node.put("commitTimeoutMs", 30_000); // much longer than stopTimeoutSeconds!
        node.put("stopTimeoutSeconds", 1);
        IcebergConfig config = IcebergConfig.fromMaps(conn, node, Collections.emptyMap());

        TapTable tapTable = TestFixtures.simpleTapTable("hanging_tbl");
        createV2Table(trackedCatalog, config, tapTable);

        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        CountDownLatch releaseCommit = new CountDownLatch(1);
        TableCommitter hangingCommitter =
                new TableCommitter(new CommitPlanner(commitUser), commitUser) {
                    @Override
                    public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                        try {
                            releaseCommit.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return CommitOutcome.outcomeUnknown(new RuntimeException("hung"));
                    }
                };

        IcebergService service =
                new IcebergService(
                        config,
                        trackedCatalog,
                        stateStore,
                        hangingCommitter,
                        new MicroBatchCoordinator(1000, 600_000),
                        null,
                        null);

        service.writeRecords(
                null,
                List.of(TestFixtures.initialInsert("hanging_tbl", Map.of("id", 1L, "name", "pending"))),
                tapTable);

        long startMs = System.currentTimeMillis();
        IcebergConnectorException ex = assertThrows(IcebergConnectorException.class, service::stop);
        long elapsedMs = System.currentTimeMillis() - startMs;
        releaseCommit.countDown();

        assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, ex.getErrorCode());
        assertTrue(elapsedMs < 5000, "Stop must time out around stopTimeoutSeconds=1s, elapsed=" + elapsedMs);
        assertTrue(catalogClosed.await(2, TimeUnit.SECONDS), "CatalogHandle must still be closed even when stop times out");
    }

    private static Table createV2Table(CatalogHandle catalog, IcebergConfig config, TapTable tapTable) {
        TableSettings settings =
                new TableSettings(
                        Collections.emptyList(), Collections.emptyList(), null, 2, Collections.emptyMap());
        Schema schema = TapSchemaMapper.toIcebergSchema(tapTable, settings, config.getWriteOptions(), 2);
        PartitionSpec spec = TapSchemaMapper.toPartitionSpec(schema, settings, 2);
        return TestFixtures.createTableWithVersion(
                catalog, "db", tapTable.getName(), schema, spec, 2, Collections.emptyMap());
    }
}
