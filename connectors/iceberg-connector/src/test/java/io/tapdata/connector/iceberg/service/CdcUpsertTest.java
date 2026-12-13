package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CdcUpsertTest {

    @Test
    void upsertsAcrossV2AndV3HandlesDeleteReinsertAndPkModification(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newInMemoryCatalog(tempDir, "db")) {
            IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 2, 60000);
            CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String commitUser = stateStore.commitUser();
            TableCommitter committer = new TableCommitter(new CommitPlanner(commitUser), commitUser);
            MicroBatchCoordinator mbc = new MicroBatchCoordinator(2, 60000L);
            List<Object> flushedOffsets = new ArrayList<>();

            IcebergService service =
                    new IcebergService(
                            config, handle, stateStore, committer, mbc, flushedOffsets::add, null);

            for (int version : new int[] {2, 3}) {
                flushedOffsets.clear();
                String tblName = "cdc_v" + version;
                Schema schema =
                        new Schema(
                                List.of(
                                        Types.NestedField.required(1, "id", Types.LongType.get()),
                                        Types.NestedField.optional(2, "name", Types.StringType.get())),
                                Set.of(1));
                Table table =
                        TestFixtures.createTableWithVersion(
                                handle, "db", tblName, schema, PartitionSpec.unpartitioned(), version, Map.of());
                TapTable tapTable = TestFixtures.simpleTapTable(tblName);

                // Batch 1 (triggers commit by size=2): INSERT 1, UPDATE 1
                service.writeRecords(
                        null,
                        List.of(
                                TestFixtures.cdcInsert(tblName, Map.of("id", 1L, "name", "v1"), "lane-1", "o1", 100L),
                                TestFixtures.cdcUpdate(
                                        tblName,
                                        Map.of("id", 1L, "name", "v1"),
                                        Map.of("id", 1L, "name", "v2"),
                                        "lane-1",
                                        "o2",
                                        101L)),
                        tapTable);

                List<Record> after1 = TestFixtures.readAllRows(table);
                assertEquals(1, after1.size());
                assertEquals("v2", after1.get(0).getField("name"));
                assertEquals(2, flushedOffsets.size());
                assertEquals("o1", ((TapCallbackOffset) flushedOffsets.get(0)).get(TapCallbackOffset.KEY_STREAM_OFFSET));
                assertEquals("o2", ((TapCallbackOffset) flushedOffsets.get(1)).get(TapCallbackOffset.KEY_STREAM_OFFSET));

                // Batch 2: PK-only DELETE 1 + re-INSERT 1
                service.writeRecords(
                        null,
                        List.of(
                                TestFixtures.cdcDelete(tblName, Map.of("id", 1L), "lane-1", "o3", 102L),
                                TestFixtures.cdcInsert(tblName, Map.of("id", 1L, "name", "reborn"), "lane-1", "o4", 103L)),
                        tapTable);

                List<Record> after2 = TestFixtures.readAllRows(table);
                assertEquals(1, after2.size());
                assertEquals("reborn", after2.get(0).getField("name"));

                // Batch 3: UPDATE modifying PK (1 -> 2) with before image, plus INSERT 3
                service.writeRecords(
                        null,
                        List.of(
                                TestFixtures.cdcUpdate(
                                        tblName,
                                        Map.of("id", 1L, "name", "reborn"),
                                        Map.of("id", 2L, "name", "moved"),
                                        "lane-1",
                                        "o5",
                                        104L),
                                TestFixtures.cdcInsert(tblName, Map.of("id", 3L, "name", "three"), "lane-1", "o6", 105L)),
                        tapTable);

                List<Record> after3 = TestFixtures.readAllRows(table);
                assertEquals(2, after3.size());
                Map<Long, String> byId = new java.util.HashMap<>();
                for (Record r : after3) {
                    byId.put((Long) r.getField("id"), (String) r.getField("name"));
                }
                assertEquals(Map.of(2L, "moved", 3L, "three"), byId);
                assertEquals(6, flushedOffsets.size());
            }
            service.stop();
        }
    }

    @Test
    void enforcesSharedSourceLaneCallbackOrderAcrossTwoTables(@TempDir Path tempDir) throws Exception {
        try (CatalogHandle handle = TestFixtures.newInMemoryCatalog(tempDir, "db")) {
            IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 2, 60000);
            CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String commitUser = stateStore.commitUser();
            TableCommitter committer = new TableCommitter(new CommitPlanner(commitUser), commitUser);
            MicroBatchCoordinator mbc = new MicroBatchCoordinator(2, 60000L);
            List<String> flushed = new ArrayList<>();

            IcebergService service =
                    new IcebergService(
                            config,
                            handle,
                            stateStore,
                            committer,
                            mbc,
                            o -> flushed.add((String) ((TapCallbackOffset) o).get(TapCallbackOffset.KEY_STREAM_OFFSET)),
                            null);

            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            TestFixtures.createTableWithVersion(handle, "db", "ta", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TestFixtures.createTableWithVersion(handle, "db", "tb", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TapTable ta = TestFixtures.simpleTapTable("ta");
            TapTable tb = TestFixtures.simpleTapTable("tb");

            // Table A receives 1 event (buffered, NOT committed yet) on shared lane-1
            service.writeRecords(
                    null,
                    List.of(TestFixtures.cdcInsert("ta", Map.of("id", 1L, "name", "a1"), "lane-1", "100", 10L)),
                    ta);
            assertTrue(flushed.isEmpty());

            // Table B receives 2 events -> commits immediately, but lane-1 MUST NOT flush yet because ta(100) is uncommitted!
            service.writeRecords(
                    null,
                    List.of(
                            TestFixtures.cdcInsert("tb", Map.of("id", 1L, "name", "b1"), "lane-1", "101", 11L),
                            TestFixtures.cdcInsert("tb", Map.of("id", 2L, "name", "b2"), "lane-1", "102", 12L)),
                    tb);
            assertTrue(flushed.isEmpty());

            // Table A receives 2nd event -> commits -> all 4 offsets flush in exact arrival order!
            service.writeRecords(
                    null,
                    List.of(TestFixtures.cdcInsert("ta", Map.of("id", 2L, "name", "a2"), "lane-1", "103", 13L)),
                    ta);
            assertEquals(List.of("100", "101", "102", "103"), flushed);
            service.stop();
        }
    }
}
