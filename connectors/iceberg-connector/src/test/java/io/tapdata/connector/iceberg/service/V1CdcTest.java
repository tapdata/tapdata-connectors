package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.schema.OperationMarkerColumn;
import io.tapdata.connector.iceberg.write.AppendOnlyStrategy;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class V1CdcTest {

    @Test
    void rollCountsOnlyTheRemainingSegmentAndStageChangesReleaseOffsets(@TempDir Path dir)
            throws Exception {
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(dir, "db");
        IcebergConfig config = TestFixtures.newTestConfig(dir, "db", 2, 60_000);
        TapTable tapTable = TestFixtures.simpleTapTable("t");
        Table table = TestFixtures.createTableWithVersion(catalog, "db", "t",
                new Schema(List.of(Types.NestedField.required(1, "id", Types.LongType.get()),
                        Types.NestedField.optional(2, "name", Types.StringType.get())), Set.of(1)),
                PartitionSpec.unpartitioned(), 1, Map.of());
        List<Object> seen = new ArrayList<>();
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String user = store.commitUser();
        MicroBatchCoordinator coordinator = new MicroBatchCoordinator(2, 60_000);
        IcebergService service = new IcebergService(config, catalog, store,
                new TableCommitter(new CommitPlanner(user), user), coordinator,
                offset -> seen.add(((TapCallbackOffset) offset).get(TapCallbackOffset.KEY_STREAM_OFFSET)), null);
        try {
            service.writeRecords(null, List.of(
                    TestFixtures.cdcInsert("t", Map.of("id", 1L), "lane", "1", 1L)), tapTable);
            // Advance only the encoded row index to avoid writing 16 million fixture rows.
            Field sessions = IcebergService.class.getDeclaredField("sessions");
            sessions.setAccessible(true);
            Field writers = TableSessionManager.class.getDeclaredField("openWriters");
            writers.setAccessible(true);
            var writer = (TableSessionManager.OpenTableWriter)
                    ((Map<?, ?>) writers.get(sessions.get(service))).get(TableIdentifier.of("db", "t"));
            Field pending = AppendOnlyStrategy.class.getDeclaredField("pendingRecords");
            pending.setAccessible(true);
            pending.setLong(writer.strategy, OperationMarkerColumn.MAX_ROWS_PER_COMMIT - 1);

            service.writeRecords(null, List.of(
                    TestFixtures.cdcInsert("t", Map.of("id", 2L), "lane", "2", 2L),
                    TestFixtures.cdcInsert("t", Map.of("id", 3L), "lane", "3", 3L)), tapTable);
            assertEquals(1, coordinator.captureCommitTarget(TableIdentifier.of("db", "t")).getBufferedRecords());
            assertEquals(List.of("1"), seen);
            service.writeRecords(null, List.of(TestFixtures.initialInsert("t", Map.of("id", 4L))), tapTable);
            assertEquals(List.of("1", "2", "3"), seen);
            service.writeRecords(null, List.of(
                    TestFixtures.cdcInsert("t", Map.of("id", 5L), "lane", "5", 5L)), tapTable);
            service.afterInitialSync(null, tapTable);
            assertEquals(List.of("1", "2", "3", "5"), seen);
            assertEquals(5, TestFixtures.readAllRows(table).size());
        } finally {
            service.stop();
        }
    }

    @Test
    void appendsWithOpMarkersMonotonicAcrossCommitsAndRestartsAndSplitsPkUpdate(@TempDir Path tempDir)
            throws Exception {
        TestFixtures.MemoryKVMap sharedState = new TestFixtures.MemoryKVMap();
        Schema baseSchema =
                new Schema(
                        List.of(
                                Types.NestedField.required(1, "id", Types.LongType.get()),
                                Types.NestedField.optional(2, "name", Types.StringType.get())),
                        Set.of(1));
        TapTable tapTable = TestFixtures.simpleTapTable("v1_orders");
        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 3, 60000);
        List<Object> callbacks = new ArrayList<>();

        long maxTsBeforeRestart;
        try (CatalogHandle handle1 = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Table table =
                    TestFixtures.createTableWithVersion(
                            handle1, "db", "v1_orders", baseSchema, PartitionSpec.unpartitioned(), 1, Map.of());
            IcebergService svc1 = newService(config, handle1, sharedState, callbacks);

            // Commit 1: INSERT, UPDATE, DELETE (3 events -> 3 rows, marks I, U, D)
            svc1.writeRecords(
                    null,
                    List.of(
                            TestFixtures.cdcInsert("v1_orders", Map.of("id", 1L, "name", "a"), "lane-1", "10", 100L),
                            TestFixtures.cdcUpdate(
                                    "v1_orders",
                                    Map.of("id", 1L, "name", "a"),
                                    Map.of("id", 1L, "name", "b"),
                                    "lane-1",
                                    "11",
                                    101L),
                            TestFixtures.cdcDelete("v1_orders", Map.of("id", 1L, "name", "b"), "lane-1", "12", 102L)),
                    tapTable);

            table.refresh();
            assertNotNull(table.schema().findField("_tapdata_op"));
            assertNotNull(table.schema().findField("_tapdata_op_ts"));
            assertEquals(3, callbacks.size());

            List<Record> after1 = TestFixtures.readAllRows(table);
            assertEquals(3, after1.size());
            after1.sort(Comparator.comparingLong(r -> (Long) r.getField("_tapdata_op_ts")));
            assertEquals("I", after1.get(0).getField("_tapdata_op"));
            assertEquals("U", after1.get(1).getField("_tapdata_op"));
            assertEquals("D", after1.get(2).getField("_tapdata_op"));
            maxTsBeforeRestart = (Long) after1.get(2).getField("_tapdata_op_ts");
            svc1.stop();
        }

        // Simulated restart with fresh CatalogHandle reusing same stateMap -> _tapdata_op_ts MUST stay strictly greater
        try (CatalogHandle handle2 = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            IcebergService svc2 = newService(config, handle2, sharedState, callbacks);
            // Replay offset 12 (already committed -> filtered, no duplicate row!) + new INSERT id=2 + PK-changing UPDATE (2 -> 3)
            svc2.writeRecords(
                    null,
                    List.of(
                            TestFixtures.cdcDelete("v1_orders", Map.of("id", 1L, "name", "b"), "lane-1", "12", 102L),
                            TestFixtures.cdcInsert("v1_orders", Map.of("id", 2L, "name", "two"), "lane-1", "13", 103L),
                            TestFixtures.cdcUpdate(
                                    "v1_orders",
                                    Map.of("id", 2L, "name", "two"),
                                    Map.of("id", 3L, "name", "three"),
                                    "lane-1",
                                    "14",
                                    104L)),
                    tapTable);
            svc2.stop();
        }

        try (CatalogHandle reader = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Table table = reader.catalog().loadTable(TableIdentifier.of("db", "v1_orders"));
            List<Record> all = TestFixtures.readAllRows(table);
            // 3 (commit 1) + 0 (replayed offset 12 filtered) + 1 (insert id=2) + 2 (PK update 2->3 split into D + I) = 6 rows
            assertEquals(6, all.size());
            all.sort(Comparator.comparingLong(r -> (Long) r.getField("_tapdata_op_ts")));
            assertTrue((Long) all.get(3).getField("_tapdata_op_ts") > maxTsBeforeRestart);

            // Simulate downstream ROW_NUMBER() OVER (PARTITION BY id ORDER BY _tapdata_op_ts DESC) WHERE rn=1 AND _tapdata_op <> 'D'
            Map<Long, Record> latestByPk = new LinkedHashMap<>();
            for (Record r : all) {
                latestByPk.put((Long) r.getField("id"), r);
            }
            Map<Long, String> reconstructed = new LinkedHashMap<>();
            for (Map.Entry<Long, Record> e : latestByPk.entrySet()) {
                if (!"D".equals(e.getValue().getField("_tapdata_op"))) {
                    reconstructed.put(e.getKey(), (String) e.getValue().getField("name"));
                }
            }
            assertEquals(Map.of(3L, "three"), reconstructed);
            assertFalse(reconstructed.containsKey(1L));
            assertFalse(reconstructed.containsKey(2L));
        }
    }

    @Test
    void appendsExactly1000RowsFor1000NonPkChangingEvents(@TempDir Path tempDir) throws Exception {
        TestFixtures.MemoryKVMap sharedState = new TestFixtures.MemoryKVMap();
        List<Object> callbacks = new ArrayList<>();
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema baseSchema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            TestFixtures.createTableWithVersion(
                    handle, "db", "v1_bulk", baseSchema, PartitionSpec.unpartitioned(), 1, Map.of());
            TapTable tapTable = TestFixtures.simpleTapTable("v1_bulk");
            IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 250, 60000);
            IcebergService svc = newService(config, handle, sharedState, callbacks);

            List<TapRecordEvent> batch = new ArrayList<>();
            for (long i = 1; i <= 1000; i++) {
                batch.add(
                        TestFixtures.cdcUpdate(
                                "v1_bulk",
                                Map.of("id", i, "name", "old-" + i),
                                Map.of("id", i, "name", "new-" + i),
                                "lane-1",
                                String.valueOf(i),
                                1000L + i));
                if (batch.size() == 250) {
                    svc.writeRecords(null, batch, tapTable);
                    batch.clear();
                }
            }
            svc.stop();
        }
        try (CatalogHandle reader = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Table table = reader.catalog().loadTable(TableIdentifier.of("db", "v1_bulk"));
            assertEquals(1000, TestFixtures.readAllRows(table).size());
            assertEquals(1000, callbacks.size());
        }
    }

    private static IcebergService newService(
            IcebergConfig config,
            CatalogHandle handle,
            TestFixtures.MemoryKVMap stateMap,
            List<Object> callbacks) {
        CommitStateStore stateStore = new CommitStateStore(stateMap);
        String user = stateStore.commitUser();
        TableCommitter committer = new TableCommitter(new CommitPlanner(user), user);
        MicroBatchCoordinator mbc =
                new MicroBatchCoordinator(
                        config.getWriteOptions().getMicroBatchMaxRecords(),
                        config.getWriteOptions().getCommitIntervalMs());
        return new IcebergService(config, handle, stateStore, committer, mbc, callbacks::add, null);
    }
}
