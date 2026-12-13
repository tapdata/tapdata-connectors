package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.write.RecordAppendTaskWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryTest {

    @Test
    void recoversMaxSeqFromSnapshotsAndCleansPendingFilesSelectively(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            Table table =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "rec_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableIdentifier id = TableIdentifier.of("db", "rec_t");
            TableHandle th = new TableHandle(id, table);

            TestFixtures.MemoryKVMap kv = new TestFixtures.MemoryKVMap();
            CommitStateStore store = new CommitStateStore(kv);
            String myJob = store.commitUser();

            // Write seq=1 and commit directly to Iceberg WITHOUT advancing stateStore (simulating crash before state update)
            RecordAppendTaskWriter w1 =
                    new RecordAppendTaskWriter(th, myJob, 1L, IcebergWriteOptions.defaults());
            GenericRecord r1 = GenericRecord.create(schema);
            r1.setField("id", 1L);
            r1.setField("name", "committed");
            w1.write(r1);
            WriteResult wr1 = w1.complete();
            String committedPath = wr1.dataFiles()[0].location();

            CommitPlanner myPlanner = new CommitPlanner(myJob);
            TableCommitter myCommitter = new TableCommitter(myPlanner, myJob);
            myCommitter.commit(th, new CommitUnit(th, 1L, wr1, null, null, CommitTrigger.SIZE, 1L));

            // Another job commits seq=99 (must be ignored by our recovery)
            RecordAppendTaskWriter wOther =
                    new RecordAppendTaskWriter(th, "other-job", 99L, IcebergWriteOptions.defaults());
            GenericRecord rOther = GenericRecord.create(schema);
            rOther.setField("id", 2L);
            rOther.setField("name", "other");
            wOther.write(rOther);
            WriteResult wrOther = wOther.complete();
            String otherJobFile = wrOther.dataFiles()[0].location();
            new TableCommitter(new CommitPlanner("other-job"), "other-job")
                    .commit(th, new CommitUnit(th, 99L, wrOther, null, null, CommitTrigger.SIZE, 1L));

            // Case A: pending recorded for seq=1 (which ALREADY committed -> pending.seq < startingSeq=2)
            // Recovery MUST NOT delete committedPath!
            store.savePending(id, 1L, List.of(committedPath));
            CommitCoordinator coord =
                    new CommitCoordinator(myCommitter, store, 10000L, null, SecretRedactor.empty());
            try {
                long startSeq = coord.recoverTable(th);
                assertEquals(2L, startSeq);
                assertEquals(2L, store.nextSeq(id));
                assertNull(store.pendingFiles(id));
                assertTrue(Files.exists(Path.of(java.net.URI.create(committedPath))));
                assertTrue(Files.exists(Path.of(java.net.URI.create(otherJobFile))));

                // Case B: pending recorded for seq=2 (uncommitted -> pending.seq >= startingSeq=2)
                Path orphanFile = tempDir.resolve("orphan-seq2.parquet");
                Files.writeString(orphanFile, "partial-data");
                store.savePending(id, 2L, List.of(orphanFile.toUri().toString()));

                long startSeq2 = coord.recoverTable(th);
                assertEquals(2L, startSeq2);
                assertNull(store.pendingFiles(id));
                assertFalse(Files.exists(orphanFile), "Uncommitted pending file must be deleted by R3");
                assertTrue(Files.exists(Path.of(java.net.URI.create(otherJobFile))), "Other job file untouched");
            } finally {
                coord.shutdown();
            }
        }
    }
}
