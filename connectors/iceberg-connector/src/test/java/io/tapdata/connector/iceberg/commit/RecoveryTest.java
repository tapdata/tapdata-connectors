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
import static org.junit.jupiter.api.Assertions.assertThrows;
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

    @Test
    void tableCommitterClassifiesRealIcebergExceptionsAndRejectsCorruptedSeq(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(Types.NestedField.required(1, "id", Types.LongType.get())),
                            Set.of(1));
            Table table =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "exc_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableHandle th = new TableHandle(TableIdentifier.of("db", "exc_t"), table);
            CommitUnit dummyUnit =
                    new CommitUnit(
                            th,
                            1L,
                            WriteResult.builder().build(),
                            null,
                            null,
                            CommitTrigger.SIZE,
                            1L);

            TableCommitter unknownCommitter =
                    new TableCommitter(
                            new CommitPlanner("job-x") {
                                @Override
                                public org.apache.iceberg.SnapshotUpdate<?> plan(
                                        TableHandle t, CommitUnit u) {
                                    throw new org.apache.iceberg.exceptions.CommitStateUnknownException(
                                            new RuntimeException("network dropped"));
                                }
                            },
                            "job-x");
            assertEquals(CommitStatus.OUTCOME_UNKNOWN, unknownCommitter.commit(th, dummyUnit).getStatus());

            TableCommitter failedCommitter =
                    new TableCommitter(
                            new CommitPlanner("job-x") {
                                @Override
                                public org.apache.iceberg.SnapshotUpdate<?> plan(
                                        TableHandle t, CommitUnit u) {
                                    throw new org.apache.iceberg.exceptions.CommitFailedException(
                                            "conflict");
                                }
                            },
                            "job-x");
            assertEquals(CommitStatus.FAILED, failedCommitter.commit(th, dummyUnit).getStatus());

            // Corrupted non-numeric tapdata.commit-seq in snapshot summary throws ICEBERG_STATE_CORRUPTED
            RecordAppendTaskWriter w =
                    new RecordAppendTaskWriter(th, "job-corrupt", 1L, IcebergWriteOptions.defaults());
            GenericRecord r = GenericRecord.create(schema);
            r.setField("id", 1L);
            w.write(r);
            WriteResult wr = w.complete();
            org.apache.iceberg.AppendFiles append = table.newAppend();
            append.appendFile(wr.dataFiles()[0]);
            append.set(CommitPlanner.PROP_JOB_ID, "job-corrupt");
            append.set(CommitPlanner.PROP_COMMIT_SEQ, "not-a-number");
            append.commit();

            TableCommitter corruptReader =
                    new TableCommitter(new CommitPlanner("job-corrupt"), "job-corrupt");
            io.tapdata.connector.iceberg.exception.IcebergConnectorException ex =
                    assertThrows(
                            io.tapdata.connector.iceberg.exception.IcebergConnectorException.class,
                            () -> corruptReader.recover(th, 1L));
            assertEquals(
                    io.tapdata.connector.iceberg.exception.IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    ex.getErrorCode());
        }
    }

    @Test
    void postCommitCurrentSnapshotFailurePreservesCommittedOutcomeAndFiles(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            Table realTable =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "post_commit_err", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableIdentifier id = TableIdentifier.of("db", "post_commit_err");
            TableHandle realHandle = new TableHandle(id, realTable);

            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String job = store.commitUser();

            RecordAppendTaskWriter writer =
                    new RecordAppendTaskWriter(realHandle, job, 1L, IcebergWriteOptions.defaults());
            GenericRecord rec = GenericRecord.create(schema);
            rec.setField("id", 42L);
            rec.setField("name", "must-survive");
            writer.write(rec);
            WriteResult wr = writer.complete();
            Path committedDataFile = Path.of(java.net.URI.create(wr.dataFiles()[0].location()));

            java.util.concurrent.atomic.AtomicBoolean committedInCatalog =
                    new java.util.concurrent.atomic.AtomicBoolean(false);
            Table flakySnapshotTable =
                    (Table)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    Table.class.getClassLoader(),
                                    new Class<?>[] {Table.class},
                                    (proxy, method, args) -> {
                                        if ("currentSnapshot".equals(method.getName())
                                                && committedInCatalog.get()) {
                                            throw new org.apache.iceberg.exceptions.RuntimeIOException(
                                                    "Simulated metadata refresh failure after commit");
                                        }
                                        try {
                                            return method.invoke(realTable, args);
                                        } catch (java.lang.reflect.InvocationTargetException ite) {
                                            throw ite.getTargetException();
                                        }
                                    });
            TableHandle flakyHandle = new TableHandle(id, flakySnapshotTable, realHandle.format());

            CommitPlanner basePlanner = new CommitPlanner(job);
            CommitPlanner trackingPlanner =
                    new CommitPlanner(job) {
                        @Override
                        public org.apache.iceberg.SnapshotUpdate<?> plan(TableHandle th, CommitUnit u) {
                            org.apache.iceberg.SnapshotUpdate<?> realOp = basePlanner.plan(th, u);
                            return (org.apache.iceberg.SnapshotUpdate<?>)
                                    java.lang.reflect.Proxy.newProxyInstance(
                                            org.apache.iceberg.SnapshotUpdate.class.getClassLoader(),
                                            new Class<?>[] {org.apache.iceberg.SnapshotUpdate.class},
                                            (p, m, a) -> {
                                                try {
                                                    Object res = m.invoke(realOp, a);
                                                    if ("commit".equals(m.getName())) {
                                                        committedInCatalog.set(true);
                                                    }
                                                    return res;
                                                } catch (java.lang.reflect.InvocationTargetException ite) {
                                                    throw ite.getTargetException();
                                                }
                                            });
                        }
                    };

            CommitCoordinator coordinator =
                    new CommitCoordinator(
                            new TableCommitter(trackingPlanner, job),
                            store,
                            10_000L,
                            null,
                            SecretRedactor.empty());
            try {
                CommitOutcome outcome =
                        coordinator.commit(
                                flakyHandle,
                                new CommitUnit(
                                        flakyHandle, 1L, wr, null, null, CommitTrigger.SIZE, 1L));
                assertEquals(CommitStatus.COMMITTED, outcome.getStatus());
                assertEquals(-1L, outcome.getSnapshotId());
                assertTrue(
                        Files.exists(committedDataFile),
                        "Committed data file must NEVER be deleted when post-commit currentSnapshot() fails");
                assertEquals(2L, store.nextSeq(id));
                assertNull(store.pendingFiles(id));

                realTable.refresh();
                assertEquals(
                        List.of(42L),
                        TestFixtures.readAllRows(realTable).stream()
                                .map(r -> (Long) r.getField("id"))
                                .toList());
            } finally {
                coordinator.shutdown();
            }
        }
    }

    @Test
    void recoverTablePreservesLivePendingFilesWhenSnapshotCarryingJobSequenceWasExpired(
            @TempDir Path tempDir) throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            Table table =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "expired_hist_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableIdentifier id = TableIdentifier.of("db", "expired_hist_t");
            TableHandle th = new TableHandle(id, table);

            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String myJob = store.commitUser();
            TableCommitter myCommitter = new TableCommitter(new CommitPlanner(myJob), myJob);

            // Step 1: Persist pending for seq=1 and commit S1 to Iceberg, then crash before markCommitted
            RecordAppendTaskWriter w1 =
                    new RecordAppendTaskWriter(th, myJob, 1L, IcebergWriteOptions.defaults());
            GenericRecord r1 = GenericRecord.create(schema);
            r1.setField("id", 1L);
            r1.setField("name", "seq1-live");
            w1.write(r1);
            WriteResult wr1 = w1.complete();
            String seq1Path = wr1.dataFiles()[0].location();
            store.savePending(id, 1L, List.of(seq1Path));

            CommitOutcome c1 =
                    myCommitter.commit(
                            th, new CommitUnit(th, 1L, wr1, null, null, CommitTrigger.SIZE, 1L));
            assertEquals(CommitStatus.COMMITTED, c1.getStatus());
            long s1SnapshotId = table.currentSnapshot().snapshotId();

            // Step 2: External writer appends S2 (retaining F1 in S2's manifests)
            RecordAppendTaskWriter wExt =
                    new RecordAppendTaskWriter(th, "external-writer", 50L, IcebergWriteOptions.defaults());
            GenericRecord r2 = GenericRecord.create(schema);
            r2.setField("id", 2L);
            r2.setField("name", "external");
            wExt.write(r2);
            WriteResult wrExt = wExt.complete();
            new TableCommitter(new CommitPlanner("external-writer"), "external-writer")
                    .commit(th, new CommitUnit(th, 50L, wrExt, null, null, CommitTrigger.SIZE, 1L));

            // Step 3: External maintenance expires S1 (so parent chain from S2 stops at missing parent S1)
            table.expireSnapshots().expireSnapshotId(s1SnapshotId).commit();
            table.refresh();
            assertNull(table.snapshot(s1SnapshotId), "S1 must be expired from snapshot metadata");

            // Step 4: Restart recovery must preserve seq1Path and advance nextSeq past pending.seq
            CommitCoordinator coord =
                    new CommitCoordinator(myCommitter, store, 10_000L, null, SecretRedactor.empty());
            try {
                // Direct cleanupPending call must also preserve live files
                assertEquals(
                        0,
                        myCommitter.cleanupPending(
                                th, 1L, new PendingCommitFiles(1L, List.of(seq1Path))));
                long startSeq = coord.recoverTable(th);
                assertTrue(
                        Files.exists(Path.of(java.net.URI.create(seq1Path))),
                        "Live data file from expired snapshot must NOT be deleted during recovery");
                assertEquals(2L, startSeq, "startingSeq must advance past pending.seq when history is truncated");
                assertEquals(2L, store.nextSeq(id));
                assertNull(store.pendingFiles(id));

                table.refresh();
                assertEquals(
                        List.of(1L, 2L),
                        TestFixtures.readAllRows(table).stream()
                                .map(r -> (Long) r.getField("id"))
                                .sorted()
                                .toList());
            } finally {
                coord.shutdown();
            }
        }
    }
}
