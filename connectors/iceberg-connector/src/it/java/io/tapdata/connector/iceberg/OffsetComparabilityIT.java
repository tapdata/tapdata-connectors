package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapRecordEvent;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.tapdata.connector.iceberg.TestFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

/** V1 must replay every event, including events with equal or incomparable offsets (FR-016). */
class OffsetComparabilityIT {
    @TempDir Path dir;
    private final MemoryKVMap state = new MemoryKVMap();
    private final List<Object> callbacks = new ArrayList<>();

    @Test
    void distinctRowsSharingOneNumericOffsetSurviveSeparateCommits() throws Exception {
        CatalogHandle catalog = newLocalHadoopCatalog(dir, "db");
        Table table = create(catalog, "t");
        IcebergService service = open(catalog, 1);
        try {
            for (long id : List.of(1L, 2L)) {
                service.writeRecords(null, List.of(insert("t", id, 42L)), simpleTapTable("t"));
            }
            assertEquals(List.of(1L, 2L), readAllRows(table).stream()
                    .map(row -> (Long) row.getField("id")).sorted().toList());
            assertEquals(List.of(42L, 42L), callbacks);
        } finally {
            service.stop();
        }
    }

    @Test
    void replayIncludesTerminalOpaqueDelete() throws Exception {
        CatalogHandle catalog = newLocalHadoopCatalog(dir, "db");
        Table table = create(catalog, "t");
        IcebergService service = open(catalog, 2);
        Map<String, String> first = Map.of("file", "bin.003", "pos", "9");
        Map<String, String> last = Map.of("file", "bin.003", "pos", "100");
        try {
            for (int i = 0; i < 2; i++) {
                var delete = cdcDelete("t", Map.of("id", 1L, "name", "row"), "lane", null, 2L);
                delete.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, last);
                delete.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, 2L);
                service.writeRecords(null, List.of(insert("t", 1L, first), delete), simpleTapTable("t"));
            }
            service.afterInitialSync(null, simpleTapTable("t"));
            var rows = readAllRows(table);
            rows.sort(Comparator.comparingLong(row -> (Long) row.getField("_tapdata_op_ts")));
            assertEquals(List.of("I", "D", "I", "D"), rows.stream()
                    .map(row -> row.getField("_tapdata_op")).toList());
            assertEquals(List.of(first, last, first, last), callbacks);
        } finally {
            service.stop();
        }
    }

    @Test
    void laterCommitOnSharedLaneCannotSuppressRecoveryOfEarlierTable() throws Exception {
        CatalogHandle catalog = newLocalHadoopCatalog(dir, "db");
        Table a = create(catalog, "a");
        Table b = create(catalog, "b");
        IcebergService service = open(catalog, 2);
        try {
            service.writeRecords(null, List.of(insert("a", 1L, 100L)), simpleTapTable("a"));
            service.writeRecords(null, List.of(insert("b", 2L, 101L), insert("b", 3L, 102L)), simpleTapTable("b"));
            assertTrue(callbacks.isEmpty());
            assertTrue(readAllRows(a).isEmpty());
            assertEquals(2, readAllRows(b).size());

            // Recover the durable state before the original service can flush A on stop.
            IcebergService restarted = open(newLocalHadoopCatalog(dir, "db"), 1);
            try {
                restarted.writeRecords(null, List.of(insert("a", 1L, 100L)), simpleTapTable("a"));
                assertEquals(1, readAllRows(a).size());
                assertEquals(List.of(100L), callbacks);
            } finally {
                restarted.stop();
            }
        } finally {
            service.stop();
        }
    }

    private Table create(CatalogHandle catalog, String name) {
        Schema schema = new Schema(List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get())), Set.of(1));
        return createTableWithVersion(catalog, "db", name, schema, PartitionSpec.unpartitioned(), 1, Map.of());
    }

    private IcebergService open(CatalogHandle catalog, int size) {
        CommitStateStore store = new CommitStateStore(state);
        String user = store.commitUser();
        return new IcebergService(newTestConfig(dir, "db", size, 60_000), catalog, store,
                new TableCommitter(new CommitPlanner(user), user), new MicroBatchCoordinator(size, 60_000),
                callback -> callbacks.add(((TapCallbackOffset) callback).get(TapCallbackOffset.KEY_STREAM_OFFSET)), null);
    }

    private TapRecordEvent insert(String name, long id, Object offset) {
        var event = cdcInsert(name, Map.of("id", id, "name", "row"), "lane", null, id);
        event.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, offset);
        event.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, id);
        return event;
    }
}
