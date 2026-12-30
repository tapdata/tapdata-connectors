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

    @Test
    void ddlAndAfterInitialSyncCommitFailuresRecordStickyFailureAndProtectPendingManifest(
            @TempDir Path tempDir) throws Exception {
        Schema schema =
                new Schema(
                        List.of(
                                Types.NestedField.required(1, "id", Types.LongType.get()),
                                Types.NestedField.optional(2, "name", Types.StringType.get())),
                        Set.of(1));

        for (String op : List.of("afterInitialSync", "clearTable", "dropTable")) {
            Path wh = tempDir.resolve("wh_" + op);
            String tblName = "sticky_" + op;
            TableIdentifier id = TableIdentifier.of("db", tblName);
            TapTable tapTable = TestFixtures.simpleTapTable(tblName);
            // microBatchMaxRecords=10 so first writeRecords buffers without committing yet
            IcebergConfig config = TestFixtures.newTestConfig(wh, "db", 10, 60_000);

            try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(wh, "db")) {
                TestFixtures.createTableWithVersion(
                        handle, "db", tblName, schema, PartitionSpec.unpartitioned(), 2, Map.of());
                CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
                String user = store.commitUser();
                TableCommitter unknownCommitter =
                        new TableCommitter(new CommitPlanner(user), user) {
                            @Override
                            public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                                return CommitOutcome.outcomeUnknown(
                                        new CommitStateUnknownException(
                                                new RuntimeException("ambiguous commit during " + op)));
                            }
                        };
                IcebergService svc =
                        new IcebergService(
                                config,
                                handle,
                                store,
                                unknownCommitter,
                                new MicroBatchCoordinator(10, 60_000L),
                                o -> {},
                                null);
                try {
                    // Buffer 1 record (triggers ensureRecoveredLocked -> adds table to recoveredTables)
                    svc.writeRecords(
                            null,
                            List.of(
                                    TestFixtures.cdcInsert(
                                            tblName, Map.of("id", 1L, "name", "row1"), "lane-1", "1", 100L)),
                            tapTable);

                    IcebergConnectorException firstFailure =
                            assertThrows(
                                    IcebergConnectorException.class,
                                    () -> {
                                        switch (op) {
                                            case "afterInitialSync":
                                                svc.afterInitialSync(null, tapTable);
                                                break;
                                            case "clearTable":
                                                io.tapdata.entity.event.ddl.table.TapClearTableEvent clear =
                                                        new io.tapdata.entity.event.ddl.table.TapClearTableEvent();
                                                clear.setTableId(tblName);
                                                svc.clearTable(null, clear);
                                                break;
                                            case "dropTable":
                                                io.tapdata.entity.event.ddl.table.TapDropTableEvent drop =
                                                        new io.tapdata.entity.event.ddl.table.TapDropTableEvent();
                                                drop.setTableId(tblName);
                                                svc.dropTable(null, drop);
                                                break;
                                            default:
                                                throw new IllegalStateException(op);
                                        }
                                    });
                    assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, firstFailure.getErrorCode());

                    io.tapdata.connector.iceberg.commit.PendingCommitFiles originalPending =
                            store.pendingFiles(id);
                    assertNotNull(originalPending, "Pending manifest must be preserved on " + op);
                    List<String> originalFiles = List.copyOf(originalPending.getFiles());
                    assertEquals(1L, originalPending.getSeq());
                    assertEquals(1L, store.nextSeq(id));
                    assertTrue(handle.catalog().tableExists(id), "Table must not be dropped when commitLocked fails");

                    // Subsequent writeRecords on the SAME instance MUST fail fast via stickyFailure
                    // and MUST NOT overwrite the preserved pending manifest!
                    IcebergConnectorException sticky =
                            assertThrows(
                                    IcebergConnectorException.class,
                                    () ->
                                            svc.writeRecords(
                                                    null,
                                                    List.of(
                                                            TestFixtures.cdcInsert(
                                                                    tblName,
                                                                    Map.of("id", 2L, "name", "row2"),
                                                                    "lane-1",
                                                                    "2",
                                                                    101L)),
                                                    tapTable));
                    assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, sticky.getErrorCode());
                    assertEquals(originalFiles, store.pendingFiles(id).getFiles());
                    assertEquals(1L, store.nextSeq(id));
                } finally {
                    svc.closeQuietly();
                }
            }
        }

        // Also verify clearTable failure inside deleteFromRowFilter(...).commit() records redacted sticky failure
        Path whClear = tempDir.resolve("wh_clear_delete_fail");
        String secret = "SUPER_SECRET_AK_999";
        Map<String, Object> conn = new java.util.LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", whClear.toUri().toString());
        conn.put("namespace", "db");
        conn.put("secretKey", secret);
        IcebergConfig secretConfig = IcebergConfig.fromMaps(conn, Map.of("microBatchMaxRecords", 10), Map.of());

        try (CatalogHandle baseHandle = TestFixtures.newLocalHadoopCatalog(whClear, "db")) {
            Table realTable =
                    TestFixtures.createTableWithVersion(
                            baseHandle, "db", "clear_err_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            org.apache.iceberg.TableOperations realOps =
                    ((org.apache.iceberg.BaseTable) realTable).operations();
            org.apache.iceberg.TableOperations failingCommitOps =
                    (org.apache.iceberg.TableOperations)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    org.apache.iceberg.TableOperations.class.getClassLoader(),
                                    new Class<?>[] {org.apache.iceberg.TableOperations.class},
                                    (proxy, method, args) -> {
                                        if ("commit".equals(method.getName())) {
                                            throw new CommitStateUnknownException(
                                                    new RuntimeException("HMS timeout with key=" + secret));
                                        }
                                        try {
                                            return method.invoke(realOps, args);
                                        } catch (java.lang.reflect.InvocationTargetException ite) {
                                            throw ite.getTargetException();
                                        }
                                    });
            Table failingDeleteTable =
                    new org.apache.iceberg.BaseTable(failingCommitOps, realTable.name());
            org.apache.iceberg.catalog.Catalog proxyCatalog =
                    (org.apache.iceberg.catalog.Catalog)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    org.apache.iceberg.catalog.Catalog.class.getClassLoader(),
                                    new Class<?>[] {org.apache.iceberg.catalog.Catalog.class},
                                    (proxy, method, args) -> {
                                        if ("loadTable".equals(method.getName())) {
                                            return failingDeleteTable;
                                        }
                                        try {
                                            return method.invoke(baseHandle.catalog(), args);
                                        } catch (java.lang.reflect.InvocationTargetException ite) {
                                            throw ite.getTargetException();
                                        }
                                    });
            CatalogHandle wrappedHandle =
                    new CatalogHandle(proxyCatalog, baseHandle.namespaces(), () -> {});
            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user = store.commitUser();
            IcebergService svc =
                    new IcebergService(
                            secretConfig,
                            wrappedHandle,
                            store,
                            new TableCommitter(new CommitPlanner(user), user),
                            new MicroBatchCoordinator(10, 60_000L),
                            null,
                            null);
            try {
                io.tapdata.entity.event.ddl.table.TapClearTableEvent clear =
                        new io.tapdata.entity.event.ddl.table.TapClearTableEvent();
                clear.setTableId("clear_err_t");
                IcebergConnectorException ex =
                        assertThrows(IcebergConnectorException.class, () -> svc.clearTable(null, clear));
                assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, ex.getErrorCode());
                org.junit.jupiter.api.Assertions.assertFalse(
                        ex.getMessage().contains(secret), "Secret must be redacted from clearTable failure");

                IcebergConnectorException sticky =
                        assertThrows(
                                IcebergConnectorException.class,
                                () ->
                                        svc.writeRecords(
                                                null,
                                                List.of(
                                                        TestFixtures.initialInsert(
                                                                "clear_err_t", Map.of("id", 1L, "name", "a"))),
                                                TestFixtures.simpleTapTable("clear_err_t")));
                assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, sticky.getErrorCode());
            } finally {
                svc.closeQuietly();
            }
        }
    }

    @Test
    void commitLockedAbortsStrategyOnCompleteFailureAndRetainsFilesOnCommitOutcomeUnknown(
            @TempDir Path tempDir) throws Exception {
        Schema schema =
                new Schema(
                        List.of(
                                Types.NestedField.required(1, "id", Types.LongType.get()),
                                Types.NestedField.optional(2, "name", Types.StringType.get())),
                        Set.of(1));
        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 10, 60_000);

        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Table t1 =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "complete_fail_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableIdentifier id1 = TableIdentifier.of("db", "complete_fail_t");
            TableHandle th1 = new TableHandle(id1, t1);

            CommitStateStore store1 = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user1 = store1.commitUser();
            AtomicInteger commitCalls = new AtomicInteger();
            io.tapdata.connector.iceberg.commit.CommitCoordinator coord1 =
                    new io.tapdata.connector.iceberg.commit.CommitCoordinator(
                            new TableCommitter(new CommitPlanner(user1), user1) {
                                @Override
                                public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                                    commitCalls.incrementAndGet();
                                    return super.commit(tableHandle, unit);
                                }
                            },
                            store1,
                            10_000L,
                            null,
                            config.getSecretRedactor());

            // Part A: strategy.complete() throws IOException -> abort() MUST run immediately
            TableSessionManager sessions1 =
                    new TableSessionManager(config, new MicroBatchCoordinator(10, 60_000L));
            sessions1.bindCommitter(store1, coord1);
            List<MicroBatchCoordinator.CallbackReservation> cb = new ArrayList<>();
            TableSessionManager.OpenTableWriter ctx1 =
                    sessions1.getOrCreateWriterLocked(
                            th1, io.tapdata.connector.iceberg.write.SyncStage.INITIAL_SYNC, Set.of(1), cb);
            io.tapdata.connector.iceberg.write.WriteStrategy realStrategy1 = ctx1.strategy;
            org.apache.iceberg.data.GenericRecord rec1 = org.apache.iceberg.data.GenericRecord.create(schema);
            rec1.setField("id", 1L);
            rec1.setField("name", "partial");
            realStrategy1.write(io.tapdata.connector.iceberg.write.WriteEnvelope.insert(rec1, null));

            AtomicInteger abortCallsOnCompleteFail = new AtomicInteger();
            ctx1.strategy =
                    new io.tapdata.connector.iceberg.write.WriteStrategy() {
                        @Override
                        public void write(io.tapdata.connector.iceberg.write.WriteEnvelope env)
                                throws java.io.IOException {
                            realStrategy1.write(env);
                        }

                        @Override
                        public org.apache.iceberg.io.WriteResult complete() throws java.io.IOException {
                            throw new java.io.IOException("Simulated failure while closing Parquet/ORC writer");
                        }

                        @Override
                        public void abort() throws java.io.IOException {
                            abortCallsOnCompleteFail.incrementAndGet();
                            realStrategy1.abort();
                        }

                        @Override
                        public void close() throws java.io.IOException {
                            realStrategy1.close();
                        }

                        @Override
                        public long pendingRecords() {
                            return realStrategy1.pendingRecords();
                        }

                        @Override
                        public long commitSeq() {
                            return realStrategy1.commitSeq();
                        }
                    };

            IcebergConnectorException closeFail =
                    assertThrows(
                            IcebergConnectorException.class,
                            () ->
                                    sessions1.commitLocked(
                                            id1, io.tapdata.connector.iceberg.commit.CommitTrigger.FINAL));
            assertEquals(IcebergErrorCode.ICEBERG_WRITE_FAILED, closeFail.getErrorCode());
            assertEquals(
                    1,
                    abortCallsOnCompleteFail.get(),
                    "strategy.abort() MUST execute when strategy.complete() throws IOException");
            assertEquals(0, commitCalls.get(), "CommitCoordinator must not run when complete() fails");
            coord1.shutdown();

            // Part B: strategy.complete() succeeds, then commit throws OUTCOME_UNKNOWN ->
            // strategy.abort() MUST NOT run (neither inside commitLocked nor via abortQuietly/abortAllQuietly)
            Table t2 =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "unknown_keep_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableIdentifier id2 = TableIdentifier.of("db", "unknown_keep_t");
            TableHandle th2 = new TableHandle(id2, t2);

            CommitStateStore store2 = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user2 = store2.commitUser();
            io.tapdata.connector.iceberg.commit.CommitCoordinator coord2 =
                    new io.tapdata.connector.iceberg.commit.CommitCoordinator(
                            new TableCommitter(new CommitPlanner(user2), user2) {
                                @Override
                                public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                                    return CommitOutcome.outcomeUnknown(
                                            new CommitStateUnknownException(
                                                    new RuntimeException("ambiguous catalog response")));
                                }
                            },
                            store2,
                            10_000L,
                            null,
                            config.getSecretRedactor());

            TableSessionManager sessions2 =
                    new TableSessionManager(config, new MicroBatchCoordinator(10, 60_000L));
            sessions2.bindCommitter(store2, coord2);
            TableSessionManager.OpenTableWriter ctx2 =
                    sessions2.getOrCreateWriterLocked(
                            th2, io.tapdata.connector.iceberg.write.SyncStage.INITIAL_SYNC, Set.of(1), cb);
            io.tapdata.connector.iceberg.write.WriteStrategy realStrategy2 = ctx2.strategy;
            org.apache.iceberg.data.GenericRecord rec2 = org.apache.iceberg.data.GenericRecord.create(schema);
            rec2.setField("id", 2L);
            rec2.setField("name", "must-stay-on-disk");
            realStrategy2.write(io.tapdata.connector.iceberg.write.WriteEnvelope.insert(rec2, null));

            AtomicInteger abortCallsAfterComplete = new AtomicInteger();
            java.util.concurrent.atomic.AtomicReference<Path> completedFilePath =
                    new java.util.concurrent.atomic.AtomicReference<>();
            ctx2.strategy =
                    new io.tapdata.connector.iceberg.write.WriteStrategy() {
                        @Override
                        public void write(io.tapdata.connector.iceberg.write.WriteEnvelope env)
                                throws java.io.IOException {
                            realStrategy2.write(env);
                        }

                        @Override
                        public org.apache.iceberg.io.WriteResult complete() throws java.io.IOException {
                            org.apache.iceberg.io.WriteResult res = realStrategy2.complete();
                            completedFilePath.set(
                                    Path.of(java.net.URI.create(res.dataFiles()[0].location())));
                            return res;
                        }

                        @Override
                        public void abort() throws java.io.IOException {
                            abortCallsAfterComplete.incrementAndGet();
                            realStrategy2.abort();
                        }

                        @Override
                        public void close() throws java.io.IOException {
                            realStrategy2.close();
                        }

                        @Override
                        public long pendingRecords() {
                            return realStrategy2.pendingRecords();
                        }

                        @Override
                        public long commitSeq() {
                            return realStrategy2.commitSeq();
                        }
                    };

            IcebergConnectorException unknownEx =
                    assertThrows(
                            IcebergConnectorException.class,
                            () ->
                                    sessions2.commitLocked(
                                            id2, io.tapdata.connector.iceberg.commit.CommitTrigger.FINAL));
            assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, unknownEx.getErrorCode());

            // Simulate outer failBatch / commitDueTables / stop() cleanup calls
            sessions2.abortQuietly(id2);
            sessions2.abortAllQuietly();

            assertEquals(
                    0,
                    abortCallsAfterComplete.get(),
                    "strategy.abort() MUST NOT run after complete() succeeded on OUTCOME_UNKNOWN");
            assertNotNull(completedFilePath.get());
            assertTrue(
                    java.nio.file.Files.exists(completedFilePath.get()),
                    "Completed file must remain on disk for R2/R3 recovery after OUTCOME_UNKNOWN");
            coord2.shutdown();
        }
    }
}
