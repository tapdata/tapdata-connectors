package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InitialSyncTest {

    @Test
    void syncs1000RowsToV1V2V3WithoutAlteringFormatOrPropertiesAndZeroCallbacks(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newInMemoryCatalog(tempDir, "db")) {
            IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 400, 60000);
            CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String commitUser = stateStore.commitUser();
            TableCommitter committer = new TableCommitter(new CommitPlanner(commitUser), commitUser);
            MicroBatchCoordinator mbc = new MicroBatchCoordinator(400, 60000L);
            AtomicInteger callbackCount = new AtomicInteger();

            IcebergService service =
                    new IcebergService(
                            config, handle, stateStore, committer, mbc, o -> callbackCount.incrementAndGet(), null);

            for (int version : new int[] {1, 2, 3}) {
                String tblName = "t_v" + version;
                Schema schema =
                        new Schema(
                                List.of(
                                        Types.NestedField.required(1, "id", Types.LongType.get()),
                                        Types.NestedField.optional(2, "name", Types.StringType.get())),
                                Set.of(1));
                Table table =
                        TestFixtures.createTableWithVersion(
                                handle,
                                "db",
                                tblName,
                                schema,
                                PartitionSpec.unpartitioned(),
                                version,
                                Map.of("custom.prop", "keep-me"));

                TapTable tapTable = TestFixtures.simpleTapTable(tblName);
                List<TapRecordEvent> batch = new ArrayList<>();
                for (long i = 1; i <= 1000; i++) {
                    batch.add(TestFixtures.initialInsert(tblName, Map.of("id", i, "name", "row-" + i)));
                    if (batch.size() == 250) {
                        service.writeRecords(null, batch, tapTable);
                        batch.clear();
                    }
                }
                service.afterInitialSync(null, tapTable);

                table.refresh();
                assertEquals(version, TableUtil.formatVersion(table));
                assertEquals("keep-me", table.properties().get("custom.prop"));

                List<Record> rows = TestFixtures.readAllRows(table);
                assertEquals(1000, rows.size());
                rows.sort(java.util.Comparator.comparingLong(r -> (Long) r.getField("id")));

                if (version == 1) {
                    long prevOrder = -1L;
                    for (int idx = 0; idx < rows.size(); idx++) {
                        Record r = rows.get(idx);
                        assertEquals(idx + 1L, r.getField("id"));
                        assertEquals("I", r.getField("_tapdata_op"));
                        long ts = (Long) r.getField("_tapdata_op_ts");
                        assertTrue(ts > prevOrder, "V1 _tapdata_op_ts must strictly increase in write order");
                        prevOrder = ts;
                    }
                } else {
                    // V2/V3 initial sync must produce zero delete files
                    assertEquals(
                            "0",
                            table.currentSnapshot().summary().getOrDefault("total-delete-files", "0"));
                }
            }
            assertEquals(0, callbackCount.get(), "Initial sync must not flush CDC offsets");
            service.stop();
        }
    }
}
