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
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FaultRecoveryTest {

    @Test
    void recoversAllKeysAfterCallbackCrashWithDuplicatesOnlyForV1(@TempDir Path tempDir)
            throws Exception {
        for (int version : new int[] {1, 2, 3}) {
            Path warehouse = tempDir.resolve("wh_v" + version);
            TestFixtures.MemoryKVMap sharedState = new TestFixtures.MemoryKVMap();
            String tblName = "fault_v" + version;
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            TapTable tapTable = TestFixtures.simpleTapTable(tblName);
            IcebergConfig config = TestFixtures.newTestConfig(warehouse, "db", 2, 60000);

            // Run 1: commit succeeds, then callback throws (simulating process kill before offset ack)
            try (CatalogHandle h1 = TestFixtures.newLocalHadoopCatalog(warehouse, "db")) {
                TestFixtures.createTableWithVersion(
                        h1, "db", tblName, schema, PartitionSpec.unpartitioned(), version, Map.of());
                CommitStateStore store1 = new CommitStateStore(sharedState);
                String user = store1.commitUser();
                TableCommitter committer1 = new TableCommitter(new CommitPlanner(user), user);
                MicroBatchCoordinator mbc1 = new MicroBatchCoordinator(2, 60000L);
                IcebergService svc1 =
                        new IcebergService(
                                config,
                                h1,
                                store1,
                                committer1,
                                mbc1,
                                o -> {
                                    throw new RuntimeException("simulated crash during offset flush");
                                },
                                null);

                IcebergConnectorException ex =
                        assertThrows(
                                IcebergConnectorException.class,
                                () ->
                                        svc1.writeRecords(
                                                null,
                                                List.of(
                                                        TestFixtures.cdcInsert(
                                                                tblName, Map.of("id", 1L, "name", "a"), "lane-1", "10", 100L),
                                                        TestFixtures.cdcInsert(
                                                                tblName, Map.of("id", 2L, "name", "b"), "lane-1", "11", 101L)),
                                                tapTable));
                assertEquals(IcebergErrorCode.ICEBERG_OFFSET_CALLBACK_FAILED, ex.getErrorCode());

                // Sticky failure blocks subsequent writes
                IcebergConnectorException sticky =
                        assertThrows(
                                IcebergConnectorException.class,
                                () ->
                                        svc1.writeRecords(
                                                null,
                                                List.of(
                                                        TestFixtures.cdcInsert(
                                                                tblName, Map.of("id", 3L, "name", "c"), "lane-1", "12", 102L)),
                                                tapTable));
                assertEquals(IcebergErrorCode.ICEBERG_OFFSET_CALLBACK_FAILED, sticky.getErrorCode());
                svc1.closeQuietly();
            }

            // Run 2: restart reusing same stateMap, replay offsets 10 & 11, then write 12 & 13
            List<Object> flushed = new ArrayList<>();
            try (CatalogHandle h2 = TestFixtures.newLocalHadoopCatalog(warehouse, "db")) {
                CommitStateStore store2 = new CommitStateStore(sharedState);
                String user = store2.commitUser();
                TableCommitter committer2 = new TableCommitter(new CommitPlanner(user), user);
                MicroBatchCoordinator mbc2 = new MicroBatchCoordinator(2, 60000L);
                IcebergService svc2 =
                        new IcebergService(config, h2, store2, committer2, mbc2, flushed::add, null);

                svc2.writeRecords(
                        null,
                        List.of(
                                TestFixtures.cdcInsert(tblName, Map.of("id", 1L, "name", "a"), "lane-1", "10", 100L),
                                TestFixtures.cdcInsert(tblName, Map.of("id", 2L, "name", "b"), "lane-1", "11", 101L)),
                        tapTable);
                svc2.writeRecords(
                        null,
                        List.of(
                                TestFixtures.cdcInsert(tblName, Map.of("id", 3L, "name", "c"), "lane-1", "12", 102L),
                                TestFixtures.cdcInsert(tblName, Map.of("id", 4L, "name", "d"), "lane-1", "13", 103L)),
                        tapTable);
                svc2.stop();
            }

            try (CatalogHandle reader = TestFixtures.newLocalHadoopCatalog(warehouse, "db")) {
                Table table = reader.catalog().loadTable(TableIdentifier.of("db", tblName));
                List<Record> rows = TestFixtures.readAllRows(table);
                // The first two events committed before the callback failed. V1 appends both again.
                List<Long> expected = version == 1 ? List.of(1L, 1L, 2L, 2L, 3L, 4L) : List.of(1L, 2L, 3L, 4L);
                assertEquals(expected, rows.stream().map(row -> (Long) row.getField("id")).sorted().toList());
                assertEquals(4, flushed.size());
            }
        }
    }

    @Test
    void commitStateUnknownFailsWithoutRetryPreservesPendingAndFlushesNoOffsets(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            TestFixtures.createTableWithVersion(
                    handle, "db", "unknown_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TapTable tapTable = TestFixtures.simpleTapTable("unknown_t");
            IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 1, 60000);

            TestFixtures.MemoryKVMap kv = new TestFixtures.MemoryKVMap();
            CommitStateStore store = new CommitStateStore(kv);
            String user = store.commitUser();
            AtomicInteger commitAttempts = new AtomicInteger();
            TableCommitter unknownCommitter =
                    new TableCommitter(new CommitPlanner(user), user) {
                        @Override
                        public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                            commitAttempts.incrementAndGet();
                            return CommitOutcome.outcomeUnknown(
                                    new CommitStateUnknownException(new RuntimeException("network dropped")));
                        }
                    };
            List<Object> callbacks = new ArrayList<>();
            IcebergService svc =
                    new IcebergService(
                            config,
                            handle,
                            store,
                            unknownCommitter,
                            new MicroBatchCoordinator(1, 60000L),
                            callbacks::add,
                            null);

            IcebergConnectorException ex =
                    assertThrows(
                            IcebergConnectorException.class,
                            () ->
                                    svc.writeRecords(
                                            null,
                                            List.of(
                                                    TestFixtures.cdcInsert(
                                                            "unknown_t",
                                                            Map.of("id", 1L, "name", "x"),
                                                            "lane-1",
                                                            "1",
                                                            100L)),
                                            tapTable));
            assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, ex.getErrorCode());
            assertEquals(1, commitAttempts.get(), "Must NEVER retry OUTCOME_UNKNOWN");
            assertTrue(callbacks.isEmpty(), "Must NEVER flush offsets on OUTCOME_UNKNOWN");
            assertNotNull(
                    store.pendingFiles(TableIdentifier.of("db", "unknown_t")),
                    "Pending manifest must remain in stateMap for R2+R3 recovery");
            assertEquals(1L, store.nextSeq(TableIdentifier.of("db", "unknown_t")));
            svc.closeQuietly();
        }
    }
}
