package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CdcUpsertTest {

    @Test
    void partialUpdatesPreserveOmittedColumnsButAllowExplicitNull(@TempDir Path dir) throws Exception {
        for (int version : List.of(1, 2, 3)) {
            CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(dir, "db");
            String name = "partial_v" + version;
            TapTable tapTable = TestFixtures.simpleTapTable(name);
            Schema schema = new Schema(List.of(
                    Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "name", Types.StringType.get())), Set.of(1));
            Table table = TestFixtures.createTableWithVersion(
                    catalog, "db", name, schema, PartitionSpec.unpartitioned(), version, Map.of());
            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user = store.commitUser();
            List<Object> callbacks = new ArrayList<>();
            IcebergService service = new IcebergService(
                    TestFixtures.newTestConfig(dir, "db", 1, 60_000), catalog, store,
                    new TableCommitter(new CommitPlanner(user), user),
                    new MicroBatchCoordinator(1, 60_000), callbacks::add, null);
            try {
                Map<String, Object> before = Map.of("id", 1L, "name", "Alice");
                Map<String, Object> clear = new HashMap<>();
                clear.put("name", null);
                service.writeRecords(null, List.of(
                        TestFixtures.cdcUpdate(name, before, Map.of("id", 1L), "s", "1", 1L),
                        TestFixtures.cdcUpdate(name, Map.of("id", 2L, "name", "Bob"), clear, "s", "2", 2L),
                        TestFixtures.cdcUpdate(name, Map.of("id", 3L, "name", "Eve"),
                                Map.of("id", 4L), "s", "3", 3L)), tapTable);
                Map<Long, Object> values = new HashMap<>();
                for (Record row : TestFixtures.readAllRows(table)) {
                    values.put((Long) row.getField("id"), row.getField("name"));
                }
                assertEquals("Alice", values.get(1L));
                assertTrue(values.containsKey(2L));
                assertNull(values.get(2L));
                assertEquals("Eve", values.get(4L));
                assertEquals(3, callbacks.size());

                long snapshot = table.currentSnapshot().snapshotId();
                var failure = assertThrows(IcebergConnectorException.class, () -> service.writeRecords(null,
                        List.of(TestFixtures.cdcInsert(name, before, "s", "4", 4L),
                                TestFixtures.cdcUpdate(name, Map.of("id", 1L),
                                        Map.of("id", 1L), "s", "5", 5L)), tapTable));
                assertEquals(IcebergErrorCode.ICEBERG_IMAGE_MISSING, failure.getErrorCode());
                table.refresh();
                assertEquals(snapshot, table.currentSnapshot().snapshotId());
                assertEquals(3, callbacks.size());
            } finally {
                service.stop();
            }
        }
    }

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

                // Verify physical delete file formats: V2 uses a pos-delete in the table's file
                // format, V3 uses PUFFIN DV; equality deletes follow the table's file format.
                org.apache.iceberg.FileFormat expectedFormat =
                        org.apache.iceberg.FileFormat.valueOf(
                                TestFixtures.TEST_FILE_FORMAT.toUpperCase(java.util.Locale.ROOT));
                table.refresh();
                java.util.List<org.apache.iceberg.DeleteFile> snap1Deletes = new ArrayList<>();
                table.currentSnapshot().addedDeleteFiles(table.io()).forEach(snap1Deletes::add);
                assertTrue(
                        snap1Deletes.stream()
                                .anyMatch(
                                        d ->
                                                d.content() == org.apache.iceberg.FileContent.EQUALITY_DELETES
                                                        && d.format() == expectedFormat),
                        "V" + version + " must emit equality delete file in " + expectedFormat);
                if (version == 2) {
                    assertTrue(
                            snap1Deletes.stream()
                                    .anyMatch(
                                            d ->
                                                    d.content() == org.apache.iceberg.FileContent.POSITION_DELETES
                                                            && d.format() == expectedFormat),
                            "V2 same-commit dedup must emit position delete file in " + expectedFormat);
                } else {
                    assertTrue(
                            snap1Deletes.stream()
                                    .anyMatch(
                                            d ->
                                                    d.content() == org.apache.iceberg.FileContent.POSITION_DELETES
                                                            && d.format() == org.apache.iceberg.FileFormat.PUFFIN
                                                            && d.referencedDataFile() != null),
                            "V3 same-commit dedup must emit PUFFIN deletion vector with referencedDataFile");
                }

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

    @Test
    void backgroundTimedCommitFlushesLowTrafficTableAndQueuedHeartbeat(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newInMemoryCatalog(tempDir, "db")) {
            IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 100, 80);
            CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String commitUser = stateStore.commitUser();
            TableCommitter committer = new TableCommitter(new CommitPlanner(commitUser), commitUser);
            MicroBatchCoordinator mbc = new MicroBatchCoordinator(100, 80L);
            List<String> flushed = java.util.Collections.synchronizedList(new ArrayList<>());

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
            Table table =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "low_traffic", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TapTable tapTable = TestFixtures.simpleTapTable("low_traffic");

            // Write 1 row (< microBatchMaxRecords=100) and send NO subsequent writeRecords
            service.writeRecords(
                    null,
                    List.of(TestFixtures.cdcInsert("low_traffic", Map.of("id", 1L, "name", "solo"), "lane-1", "o1", 10L)),
                    tapTable);
            io.tapdata.entity.event.control.HeartbeatEvent hb =
                    new io.tapdata.entity.event.control.HeartbeatEvent();
            hb.setReferenceTime(20L);
            hb.addInfo(TapCallbackOffset.KEY_SYNC_STAGE, "CDC");
            hb.addInfo(TapCallbackOffset.KEY_NODE_IDS, List.of("lane-1"));
            hb.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, "hb-1");
            hb.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, 20L);
            service.processControl(null, hb);

            long deadline = System.currentTimeMillis() + 2000L;
            while (flushed.size() < 2 && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertEquals(List.of("o1", "hb-1"), flushed, "Background scheduler must commit and release queued heartbeat");
            List<Record> rows = TestFixtures.readAllRows(table);
            assertEquals(1, rows.size());
            assertEquals("solo", rows.get(0).getField("name"));
            service.stop();
        }
    }

    @Test
    void enforcesWriteSchemaCompatibilityPartitionPkConstraintAndPkPrecedence(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            // 1. Write schema incompatibility rejected before writing any row
            Schema intSchema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "age", Types.IntegerType.get())),
                            Set.of(1));
            Table intTable =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "strict_schema", intSchema, PartitionSpec.unpartitioned(), 2, Map.of());
            TapTable badTapTable = new TapTable("strict_schema", "strict_schema");
            java.util.LinkedHashMap<String, io.tapdata.entity.schema.TapField> fields =
                    new java.util.LinkedHashMap<>();
            io.tapdata.entity.schema.TapField idF =
                    new io.tapdata.entity.schema.TapField("id", "BIGINT").isPrimaryKey(true);
            idF.setTapType(new io.tapdata.entity.schema.type.TapNumber().bit(64));
            io.tapdata.entity.schema.TapField ageF =
                    new io.tapdata.entity.schema.TapField("age", "VARCHAR");
            ageF.setTapType(new io.tapdata.entity.schema.type.TapString());
            fields.put("id", idF);
            fields.put("age", ageF);
            badTapTable.setNameFieldMap(fields);

            IcebergConfig cfg = TestFixtures.newTestConfig(tempDir, "db", 1, 60000);
            CommitStateStore st1 = new CommitStateStore(new TestFixtures.MemoryKVMap());
            IcebergService svc1 =
                    new IcebergService(
                            cfg,
                            TestFixtures.newLocalHadoopCatalog(tempDir, "db"),
                            st1,
                            new TableCommitter(new CommitPlanner(st1.commitUser()), st1.commitUser()),
                            new MicroBatchCoordinator(1, 60000L),
                            o -> {},
                            null);
            io.tapdata.connector.iceberg.exception.IcebergConnectorException schemaEx =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            io.tapdata.connector.iceberg.exception.IcebergConnectorException.class,
                            () ->
                                    svc1.writeRecords(
                                            null,
                                            List.of(TestFixtures.initialInsert("strict_schema", Map.of("id", 1L, "age", "not-int"))),
                                            badTapTable));
            assertEquals(
                    io.tapdata.connector.iceberg.exception.IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    schemaEx.getErrorCode());
            assertEquals(0, TestFixtures.readAllRows(intTable).size());
            svc1.stop();

            // 2. Partition source column NOT in PK rejected on V2 writeRecords
            Schema partSchema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "dt", Types.DateType.get())),
                            Set.of(1));
            PartitionSpec badSpec = PartitionSpec.builderFor(partSchema).day("dt").build();
            TestFixtures.createTableWithVersion(handle, "db", "bad_part", partSchema, badSpec, 2, Map.of());
            TapTable partTap = new TapTable("bad_part", "bad_part");
            java.util.LinkedHashMap<String, io.tapdata.entity.schema.TapField> pFields =
                    new java.util.LinkedHashMap<>();
            pFields.put("id", idF);
            io.tapdata.entity.schema.TapField dtF = new io.tapdata.entity.schema.TapField("dt", "DATE");
            dtF.setTapType(new io.tapdata.entity.schema.type.TapDate());
            pFields.put("dt", dtF);
            partTap.setNameFieldMap(pFields);

            CommitStateStore st2 = new CommitStateStore(new TestFixtures.MemoryKVMap());
            IcebergService svc2 =
                    new IcebergService(
                            cfg,
                            TestFixtures.newLocalHadoopCatalog(tempDir, "db"),
                            st2,
                            new TableCommitter(new CommitPlanner(st2.commitUser()), st2.commitUser()),
                            new MicroBatchCoordinator(1, 60000L),
                            o -> {},
                            null);
            io.tapdata.connector.iceberg.exception.IcebergConnectorException partEx =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            io.tapdata.connector.iceberg.exception.IcebergConnectorException.class,
                            () ->
                                    svc2.writeRecords(
                                            null,
                                            List.of(
                                                    TestFixtures.cdcInsert(
                                                            "bad_part",
                                                            Map.of("id", 1L, "dt", java.time.LocalDate.of(2026, 12, 13)),
                                                            "lane-1",
                                                            "o1",
                                                            1L)),
                                            partTap));
            assertEquals(
                    io.tapdata.connector.iceberg.exception.IcebergErrorCode.ICEBERG_PARTITION_UPSERT_UNSUPPORTED,
                    partEx.getErrorCode());
            svc2.stop();

            // 3. PK resolution precedence: settings.primaryKeys > table identifierFields > TapTable PK
            Schema dualKeySchema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.required(2, "biz_id", Types.LongType.get()),
                                    Types.NestedField.optional(3, "val", Types.StringType.get())),
                            Set.of(1));
            Table dualTable =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "pk_prec", dualKeySchema, PartitionSpec.unpartitioned(), 2, Map.of());
            TapTable tapWithoutPk = new TapTable("pk_prec", "pk_prec");
            java.util.LinkedHashMap<String, io.tapdata.entity.schema.TapField> dkFields =
                    new java.util.LinkedHashMap<>();
            io.tapdata.entity.schema.TapField f1 = new io.tapdata.entity.schema.TapField("id", "BIGINT");
            f1.setTapType(new io.tapdata.entity.schema.type.TapNumber().bit(64));
            io.tapdata.entity.schema.TapField f2 = new io.tapdata.entity.schema.TapField("biz_id", "BIGINT");
            f2.setTapType(new io.tapdata.entity.schema.type.TapNumber().bit(64));
            io.tapdata.entity.schema.TapField f3 = new io.tapdata.entity.schema.TapField("val", "VARCHAR");
            f3.setTapType(new io.tapdata.entity.schema.type.TapString());
            dkFields.put("id", f1);
            dkFields.put("biz_id", f2);
            dkFields.put("val", f3);
            tapWithoutPk.setNameFieldMap(dkFields);

            // Without settings.primaryKeys and without TapTable PK, falls back to Iceberg table identifierFields ([id])
            CommitStateStore st3 = new CommitStateStore(new TestFixtures.MemoryKVMap());
            IcebergService svc3 =
                    new IcebergService(
                            cfg,
                            TestFixtures.newLocalHadoopCatalog(tempDir, "db"),
                            st3,
                            new TableCommitter(new CommitPlanner(st3.commitUser()), st3.commitUser()),
                            new MicroBatchCoordinator(2, 60000L),
                            o -> {},
                            null);
            svc3.writeRecords(
                    null,
                    List.of(
                            TestFixtures.cdcInsert("pk_prec", Map.of("id", 1L, "biz_id", 10L, "val", "a"), "lane-1", "1", 1L),
                            TestFixtures.cdcUpdate("pk_prec", Map.of("id", 1L, "biz_id", 10L), Map.of("id", 1L, "biz_id", 10L, "val", "b"), "lane-1", "2", 2L)),
                    tapWithoutPk);
            List<Record> precRows = TestFixtures.readAllRows(dualTable);
            assertEquals(1, precRows.size());
            assertEquals("b", precRows.get(0).getField("val"));
            svc3.stop();

            // With explicit settings.primaryKeys=["biz_id"], settings overrides table identifierFields ([id])
            Map<String, Object> connMap = Map.of("catalogType", "hadoop", "warehouse", tempDir.toUri().toString(), "namespace", "db");
            Map<String, Object> nodeMap = Map.of("microBatchMaxRecords", 2, "commitIntervalMs", 60000);
            Map<String, Object> tblMap = Map.of("pk_prec", Map.of("primaryKeys", List.of("biz_id")));
            IcebergConfig overrideCfg = IcebergConfig.fromMaps(connMap, nodeMap, tblMap);
            CommitStateStore st4 = new CommitStateStore(new TestFixtures.MemoryKVMap());
            IcebergService svc4 =
                    new IcebergService(
                            overrideCfg,
                            TestFixtures.newLocalHadoopCatalog(tempDir, "db"),
                            st4,
                            new TableCommitter(new CommitPlanner(st4.commitUser()), st4.commitUser()),
                            new MicroBatchCoordinator(2, 60000L),
                            o -> {},
                            null);
            svc4.writeRecords(
                    null,
                    List.of(
                            TestFixtures.cdcInsert("pk_prec", Map.of("id", 2L, "biz_id", 10L, "val", "override-by-biz"), "lane-1", "3", 3L),
                            TestFixtures.cdcInsert("pk_prec", Map.of("id", 3L, "biz_id", 20L, "val", "second"), "lane-1", "4", 4L)),
                    tapWithoutPk);
            List<Record> overrideRows = TestFixtures.readAllRows(dualTable);
            assertEquals(2, overrideRows.size());
            Map<Long, String> byBiz = new java.util.HashMap<>();
            for (Record r : overrideRows) {
                byBiz.put((Long) r.getField("biz_id"), (String) r.getField("val"));
            }
            assertEquals(Map.of(10L, "override-by-biz", 20L, "second"), byBiz);
            svc4.stop();
        }
    }
}
