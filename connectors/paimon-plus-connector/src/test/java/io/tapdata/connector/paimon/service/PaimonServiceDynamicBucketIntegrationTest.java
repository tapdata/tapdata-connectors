package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.PaimonConnector;
import io.tapdata.connector.paimon.exception.PaimonFatalWriteException;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonServiceDynamicBucketIntegrationTest {

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"SYNC", "async"})
    void reportedProductionDdlMustWriteAndReadWithOriginalMaintenanceMode(String inputMode) throws Exception {
        PaimonConfig config = config("reported-ddl-" + inputMode);
        PaimonService service = service(config);
        try {
            String name = "future_inhousedate";
            Schema schema = io.tapdata.connector.paimon.FutureInhouseDateFixture.schema(inputMode);
            catalog(service).createTable(Identifier.create(DATABASE, name), schema, false);
            TapTable tap = new TapTable(name);
            for (org.apache.paimon.types.DataField field : schema.fields()) {
                TapField tapField = new TapField(field.name(), field.type().toString());
                int keyIndex = schema.primaryKeys().indexOf(field.name());
                if (keyIndex >= 0) { tapField.primaryKeyPos(keyIndex + 1); }
                tap.add(tapField);
            }
            int date = (int) java.time.LocalDate.of(2026, 9, 7).toEpochDay();
            Map<String, Object> data = map("ConfirmNo", "C001", "InhouseDate", date,
                    "Rooms", 2, "RoomRate", new java.math.BigDecimal("123.45"), "Resort", "R01",
                    "ExtractionDate", date, "ExtractionHour", 12,
                    "LastModified", java.sql.Timestamp.valueOf("2026-09-07 12:00:00.123456"),
                    "ods_updated_at", java.sql.Timestamp.valueOf("2026-09-07 12:00:00.123"),
                    "pt_extractiondate", 20260907, "op", "u");
            service.writeRecords(Collections.singletonList(cdcInsert(name, data)), tap, context(stateMap()));
            FileStoreTable table = (FileStoreTable) catalog(service).getTable(Identifier.create(DATABASE, name));
            assertEquals(BucketMode.HASH_DYNAMIC, table.bucketMode());
            assertEquals(org.apache.paimon.CoreOptions.fromMap(Collections.singletonMap(
                            "snapshot.expire.execution-mode", inputMode)).snapshotExpireExecutionMode(),
                    table.coreOptions().snapshotExpireExecutionMode());
            assertEquals(inputMode, table.options().get("snapshot.expire.execution-mode"));
            List<InternalRow> rows = readRows(table);
            assertEquals(1, rows.size());
            assertEquals(2, rows.get(0).getInt(2));
            assertEquals(new java.math.BigDecimal("123.45"), rows.get(0).getDecimal(3, 18, 2).toBigDecimal());
            assertEquals(20260907, rows.get(0).getInt(9));
        } finally { service.close(); }
        try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(
                java.nio.file.Paths.get(config.getDiskTmpDir()))) {
            assertEquals(0, files.count(), "成功停止后预检 RocksDB 和 writer Spill 均须释放");
        }
    }

    private static final String DATABASE = "default";

    @TempDir
    java.nio.file.Path tempDir;

    @ParameterizedTest
    @ValueSource(ints = {2, -1})
    void activeWriterKeepsItsLayoutAfterExternalReorder(int buckets) throws Exception {
        String name = "reordered";
        PaimonConfig config = config(name);
        config.setEnablePrimaryKeyUpdate(true);
        TapConnectorContext context = context(stateMap());
        Identifier identifier = Identifier.create(DATABASE, name);
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT()).column("a", DataTypes.INT()).column("b", DataTypes.INT())
                .primaryKey("id").option("bucket", Integer.toString(buckets))
                .option("changelog-producer", "input")
                .option("write-buffer-size", "1mb").build();
        TapTable source = threeIntColumns(name);
        Map<String, Object> existing = map("id", 3, "a", 30, "b", 300);
        Map<String, Object> inserted = map("id", 1, "a", 10, "b", 3);
        Map<String, Object> updated = map("id", 2, "a", 10, "b", 3);
        try (PaimonService writer = service(config); PaimonService external = service(config)) {
            Catalog catalog = catalog(writer);
            catalog.createTable(identifier, schema, false);
            writer.writeRecords(Collections.singletonList(cdcInsert(name, existing)), source, context);
            Object originalWriter = derivedCache(writer, "tableWriteContexts").get(identifier.getFullName());
            assertNotNull(originalWriter);

            Catalog ddl = catalog(external);
            ddl.alterTable(identifier, SchemaChange.updateColumnPosition(SchemaChange.Move.first("b")), false);
            catalog.invalidateTable(identifier);
            FileStoreTable reordered = (FileStoreTable) catalog.getTable(identifier);
            assertEquals(Arrays.asList("b", "id", "a"), reordered.rowType().getFieldNames());
            // Ten other live tables evict the first table from the former ten-entry field cache.
            for (int i = 0; i < 10; i++) {
                String other = "other_" + i;
                catalog.createTable(Identifier.create(DATABASE, other), schema, false);
                writer.writeRecords(Collections.singletonList(cdcInsert(other, existing)), threeIntColumns(other), context);
            }
            writer.writeRecords(Collections.singletonList(cdcInsert(name, inserted)), source, context);
            assertStoredRows(reordered, existing, inserted);
            writer.writeRecords(Collections.singletonList(cdcUpdate(name, inserted, updated)), source, context);
            assertStoredRows(reordered, existing, updated);

            // The final rows alone cannot distinguish DELETE/INSERT from UPDATE_BEFORE/UPDATE_AFTER.
            List<InternalRow> changes = readLatestChangelogRows(reordered);
            assertEquals(2, changes.size());
            int idIndex = reordered.rowType().getFieldIndex("id");
            Map<Integer, RowKind> kindById = new LinkedHashMap<>();
            for (InternalRow change : changes) {
                kindById.put(change.getInt(idIndex), change.getRowKind());
            }
            assertEquals(RowKind.DELETE, kindById.get(1), "changelog for the old primary key");
            assertEquals(RowKind.INSERT, kindById.get(2), "changelog for the new primary key");

            writer.writeRecords(Collections.singletonList(cdcDelete(name, updated)), source, context);
            assertStoredRows(reordered, existing);
            assertSame(originalWriter, derivedCache(writer, "tableWriteContexts").get(identifier.getFullName()));
        }

        try (PaimonService restarted = service(config)) {
            restarted.writeRecords(Collections.singletonList(cdcInsert(name, inserted)), source, context);
            assertStoredRows(catalog(restarted).getTable(identifier), existing, inserted);
        }
    }

    private TapTable threeIntColumns(String name) {
        return new TapTable(name).add(new TapField("id", "INT").primaryKeyPos(1))
                .add(new TapField("a", "INT")).add(new TapField("b", "INT"));
    }

    @SafeVarargs
    private final void assertStoredRows(Table table, Map<String, Object>... expected) throws Exception {
        List<Map<String, Object>> actual = new ArrayList<>();
        RowType type = table.rowType();
        for (InternalRow row : readRows(table)) {
            actual.add(map("id", row.getInt(type.getFieldIndex("id")),
                    "a", row.getInt(type.getFieldIndex("a")), "b", row.getInt(type.getFieldIndex("b"))));
        }
        assertEquals(expected.length, actual.size(), actual.toString());
        assertTrue(actual.containsAll(Arrays.asList(expected)), actual.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"fixed", "dynamic"})
    void commaInCompositeKeyMustNotOverwriteOrDeleteAnotherRow(String mode) throws Exception {
        String name = "comma_key";
        PaimonConfig config = config(name);
        config.setBucketMode(mode);
        config.setHashKey(true);
        TapTable source = new TapTable(name).add(new TapField("value", "STRING"));
        for (int i = 1; i <= 6; i++) {
            source.add(new TapField("pk" + i, "STRING").primaryKeyPos(i));
        }
        Map<String, Object> first = map("pk1", "a,b", "pk2", "c", "pk3", "", "pk4", "四",
                "pk5", "[x]", "pk6", "x:y", "value", "first");
        Map<String, Object> second = new LinkedHashMap<>(first);
        second.put("pk1", "a");
        second.put("pk2", "b,c");
        second.put("value", "second");
        TapConnectorContext context = context(stateMap());
        try (PaimonService writer = service(config)) {
            assertTrue(writer.createTable(source));
            writer.writeRecords(Arrays.asList(cdcInsert(name, first), cdcInsert(name, second)),
                    source, context);
            FileStoreTable target = (FileStoreTable) catalog(writer).getTable(Identifier.create(DATABASE, name));
            assertEquals("fixed".equals(mode) ? BucketMode.HASH_FIXED : BucketMode.HASH_DYNAMIC,
                    target.bucketMode());
            assertEquals(PaimonSyntheticHashKey.VERSION, target.options().get(PaimonSyntheticHashKey.VERSION_OPTION));
            assertEquals(2, readRows(target).size());
        }

        source.setLogicPrimaries(Arrays.asList("pk6", "pk5", "pk4", "pk3", "pk2", "pk1"));
        try (PaimonService restarted = service(config)) {
            Map<String, Object> updated = new LinkedHashMap<>(second);
            updated.put("value", "updated second");
            restarted.writeRecords(Collections.singletonList(cdcUpdate(name, second, updated)), source, context);
            restarted.writeRecords(Collections.singletonList(cdcDelete(name, first)), source, context);
            Table target = catalog(restarted).getTable(Identifier.create(DATABASE, name));
            List<InternalRow> remaining = readRows(target);
            assertEquals(1, remaining.size());
            int value = target.rowType().getFieldIndex("value");
            assertEquals("updated second", remaining.get(0).getString(value).toString());
        }
    }

    @Test
    void unversionedSyntheticTableMustRejectWritesAndPreserveLegacyRow() throws Exception {
        String name = "legacy_hash";
        PaimonConfig config = config(name);
        config.setBucketMode("fixed");
        TapConnectorContext context = context(stateMap());
        Map<String, Object> data = syntheticHashData("legacy");
        TapTable oldTarget = new TapTable(name)
                .add(new TapField("_hash_key", "VARCHAR(32)").primaryKeyPos(1))
                .add(new TapField("value", "STRING"));
        for (int i = 1; i <= 6; i++) {
            oldTarget.add(new TapField("pk" + i, "INT"));
        }
        Map<String, Object> stored = new LinkedHashMap<>(data);
        stored.put("_hash_key", "41d2396c50ba2f0304f98083541db0df"); // MD5 of [1,2,3,4,5,6]
        try (PaimonService seed = service(config)) {
            seed.createTable(oldTarget);
            seed.writeRecords(Collections.singletonList(cdcInsert(name, stored)), oldTarget, context);
        }

        config.setHashKey(true);
        PaimonService writer = service(config);
        try {
            FileStoreTable target = (FileStoreTable) catalog(writer).getTable(Identifier.create(DATABASE, name));
            Long snapshot = target.snapshotManager().latestSnapshotIdFromFileSystem();
            TapTable source = syntheticHashTapTable(name, false);
            PaimonFatalWriteException error = assertThrows(PaimonFatalWriteException.class, () ->
                    writer.writeRecords(Collections.singletonList(cdcDelete(name, data)), source, context));
            assertTrue(error.getMessage().contains("Rebuild the target from source"));
            assertEquals(snapshot, target.snapshotManager().latestSnapshotIdFromFileSystem());
            List<InternalRow> rows = readRows(target);
            assertEquals(1, rows.size());
            assertEquals(stored.get("_hash_key"), rows.get(0).getString(0).toString());
        } finally {
            assertThrows(PaimonFatalWriteException.class, writer::close);
        }
    }

    @Test
    void syntheticHashKeyMustWriteThroughHashDynamicWithoutMutatingSource() throws Exception {
        PaimonConfig config = config("synthetic-hash-dynamic");
        config.setHashKey(true);
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable = syntheticHashTapTable("synthetic_hash_t", false);
        Map<String, Object> sourceData = syntheticHashData("value");
        Map<String, Object> originalSourceData = new LinkedHashMap<>(sourceData);

        PaimonService service = service(config);
        try {
            createSyntheticHashDynamicTable(catalog(service), "synthetic_hash_t");
            service.writeRecords(
                    Collections.singletonList(cdcInsert("synthetic_hash_t", sourceData)),
                    tapTable,
                    context(stateMap));

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "synthetic_hash_t")));
            assertEquals(1, rows.size());
            assertEquals(
                    service.toHash(tapTable.primaryKeys(true), sourceData),
                    rows.get(0).getString(1).toString());
            assertEquals(originalSourceData, sourceData);
            assertFalse(sourceData.containsKey("_hash_key"));
        } finally {
            service.close();
        }
    }

    @Test
    void syntheticHashKeyInitialSyncMustCommitOnlyAfterInitialSyncCallback() throws Exception {
        PaimonConfig config = config("synthetic-hash-initial");
        config.setHashKey(true);
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable = syntheticHashTapTable("synthetic_initial_t", false);
        Map<String, Object> sourceData = syntheticHashData("initial");

        PaimonService service = service(config);
        try {
            createSyntheticHashDynamicTable(catalog(service), "synthetic_initial_t");
            TapConnectorContext connectorContext = context(stateMap);
            TapInsertRecordEvent event =
                    new TapInsertRecordEvent()
                            .init()
                            .table("synthetic_initial_t")
                            .after(sourceData);
            event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");

            service.writeRecords(
                    Collections.singletonList(event), tapTable, connectorContext);
            FileStoreTable targetTable =
                    (FileStoreTable)
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "synthetic_initial_t"));
            assertNull(targetTable.snapshotManager().latestSnapshotIdFromFileSystem());

            service.afterInitialSync(connectorContext, tapTable);

            assertEquals(1L, targetTable.snapshotManager().latestSnapshotIdFromFileSystem());
            List<InternalRow> rows = readRows(targetTable);
            assertEquals(1, rows.size());
            assertEquals(
                    service.toHash(tapTable.primaryKeys(true), sourceData),
                    rows.get(0).getString(1).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void syntheticHashKeyMustSupportKeyDynamicUpdateDeleteAndNullPartition()
            throws Exception {
        PaimonConfig config = config("synthetic-key-dynamic");
        config.setHashKey(true);
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable = syntheticHashTapTable("synthetic_key_t", true);

        PaimonService service = service(config);
        try {
            createSyntheticKeyDynamicTable(catalog(service), "synthetic_key_t");
            TapConnectorContext connectorContext = context(stateMap);
            Map<String, Object> inserted = syntheticHashData("old", 1);
            Map<String, Object> moved = syntheticHashData("moved", 2);
            service.writeRecords(
                    Collections.singletonList(cdcInsert("synthetic_key_t", inserted)),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate("synthetic_key_t", inserted, moved)),
                    tapTable,
                    connectorContext);

            List<InternalRow> movedRows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "synthetic_key_t")));
            assertEquals(1, movedRows.size());
            assertEquals(2, movedRows.get(0).getInt(0));
            assertEquals("moved", movedRows.get(0).getString(1).toString());
            assertEquals(
                    service.toHash(tapTable.primaryKeys(true), moved),
                    movedRows.get(0).getString(2).toString());

            service.writeRecords(
                    Collections.singletonList(cdcDelete("synthetic_key_t", moved)),
                    tapTable,
                    connectorContext);
            assertEquals(
                    0,
                    readRows(
                                    catalog(service)
                                            .getTable(
                                                    Identifier.create(
                                                            DATABASE,
                                                            "synthetic_key_t")))
                            .size());

            Map<String, Object> nullPartition = syntheticHashData("null-partition", null);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert("synthetic_key_t", nullPartition)),
                    tapTable,
                    connectorContext);
            List<InternalRow> nullPartitionRows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "synthetic_key_t")));
            assertEquals(1, nullPartitionRows.size());
            assertTrue(nullPartitionRows.get(0).isNullAt(0));
            assertEquals(
                    service.toHash(tapTable.primaryKeys(true), nullPartition),
                    nullPartitionRows.get(0).getString(2).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void hashDynamicShouldRemainUniqueAcrossRealServiceRestart() throws Exception {
        PaimonConfig config = config("hash-service");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable = new TapTable("hash_t")
                // Deliberately differ from the target Paimon RowType order.
                .add(new TapField("value", "STRING"))
                .add(new TapField("id", "INT").primaryKeyPos(1));

        PaimonService first = service(config);
        try {
            createHashDynamicTable(catalog(first), "hash_t");
            first.writeRecords(
                    Collections.singletonList(cdcInsert("hash_t", map("value", "v1", "id", 1))),
                    tapTable,
                    context(stateMap));
        } finally {
            first.close();
        }

        PaimonService restarted = service(config);
        try {
            restarted.writeRecords(
                    Collections.singletonList(cdcUpdateAfter(
                            "hash_t", map("value", "v2", "id", 1))),
                    tapTable,
                    context(stateMap));

            List<InternalRow> rows = readRows(catalog(restarted).getTable(
                    Identifier.create(DATABASE, "hash_t")));
            assertEquals(1, rows.size());
            assertEquals(1, rows.get(0).getInt(0));
            assertEquals("v2", rows.get(0).getString(1).toString());
        } finally {
            restarted.close();
        }
    }

    @Test
    void keyDynamicAfterOnlyUpdateShouldMovePartitionThroughRealService() throws Exception {
        PaimonConfig config = config("key-service");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable = new TapTable("key_t")
                // Target RowType is pt,id,value; event metadata order must not affect conversion.
                .add(new TapField("value", "STRING"))
                .add(new TapField("id", "INT").primaryKeyPos(1))
                .add(new TapField("pt", "INT"));

        PaimonService first = service(config);
        try {
            createKeyDynamicTable(catalog(first), "key_t");
            first.writeRecords(
                    Collections.singletonList(cdcInsert(
                            "key_t", map("value", "old", "id", 10, "pt", 1))),
                    tapTable,
                    context(stateMap));
        } finally {
            first.close();
        }

        PaimonService restarted = service(config);
        try {
            restarted.writeRecords(
                    Collections.singletonList(cdcUpdateAfter(
                            "key_t", map("value", "new", "id", 10, "pt", 2))),
                    tapTable,
                    context(stateMap));

            List<InternalRow> rows = readRows(catalog(restarted).getTable(
                    Identifier.create(DATABASE, "key_t")));
            assertEquals(1, rows.size());
            assertEquals(2, rows.get(0).getInt(0));
            assertEquals(10, rows.get(0).getInt(1));
            assertEquals("new", rows.get(0).getString(2).toString());
        } finally {
            restarted.close();
        }
    }

    @Test
    void hashFixedDeduplicateBatchMustRejectDefaultedNullBeforeCreatingWriter()
            throws Exception {
        PaimonConfig config = config("fixed-deduplicate-default-null");
        Map<String, Object> persistedState = new ConcurrentHashMap<>();
        TapTable tapTable =
                new TapTable("fixed_default_null_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1));

        PaimonService service = service(config);
        try {
            createFixedDefaultedTable(catalog(service), "fixed_default_null_t");
            FileStoreTable target =
                    (FileStoreTable)
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "fixed_default_null_t"));

            // Paimon 1.3.1 DefaultValueRow would replace the second event's explicit null with
            // the schema default. The connector must reject the entire batch before the first
            // valid event creates a TableWriteImpl or advances a commit identifier.
            // Sources:
            // https://github.com/apache/paimon/blob/release-1.3.1/paimon-common/src/main/java/org/apache/paimon/casting/DefaultValueRow.java#L209-L228
            // https://github.com/apache/paimon/blob/release-1.3.1/paimon-core/src/main/java/org/apache/paimon/table/sink/TableWriteImpl.java#L187-L213
            PaimonFatalWriteException failure =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    service.writeRecords(
                                            java.util.Arrays.asList(
                                                    cdcInsert(
                                                            "fixed_default_null_t",
                                                            map(
                                                                    "value",
                                                                    "valid-first",
                                                                    "id",
                                                                    1)),
                                                    cdcUpdateAfter(
                                                            "fixed_default_null_t",
                                                            map("value", null, "id", 1))),
                                            tapTable,
                                            context(stateMap(persistedState))));

            assertTrue(
                    failure.getMessage()
                            .contains(
                                    "PAIMON_DEDUPLICATE_INCOMPLETE_UPDATE_AFTER"));
            assertTrue(
                    failure.getMessage()
                            .contains("defaultedNullFields=[value]"));
            assertNull(target.snapshotManager().latestSnapshotIdFromFileSystem());
            assertEquals(0, tableWriteContextCount(service));
            assertTrue(persistedState.isEmpty());
        } finally {
            assertThrows(PaimonFatalWriteException.class, service::close);
        }
    }

    @Test
    void hashFixedDeduplicateUpdateAfterMustPersistNullableNullWithoutDefault()
            throws Exception {
        PaimonConfig config = config("fixed-deduplicate-null");
        TapTable tapTable =
                new TapTable("fixed_nullable_null_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1));

        PaimonService service = service(config);
        try {
            createFixedNonPartitionedTable(catalog(service), "fixed_nullable_null_t");
            TapConnectorContext connectorContext = context(stateMap());
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "fixed_nullable_null_t",
                                    map("value", "old", "id", 1))),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdateAfter(
                                    "fixed_nullable_null_t",
                                    map("value", null, "id", 1))),
                    tapTable,
                    connectorContext);

            // Paimon 1.3.1 DeduplicateMergeFunction#add keeps the latest complete value.
            // With no DataField default, an explicit nullable null must remain a real null.
            // Source:
            // https://github.com/apache/paimon/blob/release-1.3.1/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/DeduplicateMergeFunction.java#L27-L48
            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "fixed_nullable_null_t")));
            assertEquals(1, rows.size());
            assertEquals(1, rows.get(0).getInt(0));
            assertTrue(rows.get(0).isNullAt(1));
        } finally {
            service.close();
        }
    }

    @Test
    void connectorDropRecreateMustUseNewPhysicalFieldOrder() throws Exception {
        PaimonConfig config = config("ddl-schema-generation");
        TapTable tapTable =
                new TapTable("ddl_schema_t")
                        .add(new TapField("left_value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("right_value", "STRING"));

        PaimonService service = service(config);
        try {
            Catalog catalog = catalog(service);
            createFixedSchemaOrderTable(catalog, "ddl_schema_t", false);
            TapConnectorContext connectorContext = context(stateMap());
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "ddl_schema_t",
                                    map(
                                            "id",
                                            1,
                                            "left_value",
                                            "old-left",
                                            "right_value",
                                            "old-right"))),
                    tapTable,
                    connectorContext);

            service.dropTable("ddl_schema_t");
            createFixedSchemaOrderTable(catalog, "ddl_schema_t", true);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "ddl_schema_t",
                                    map(
                                            "id",
                                            2,
                                            "left_value",
                                            "new-left",
                                            "right_value",
                                            "new-right"))),
                    tapTable,
                    connectorContext);

            // Paimon 1.3.1 CachingCatalog#dropTable invalidates Paimon's own cached Table.
            // The new writer must use the recreated table's right_value,id,left_value layout.
            // Source:
            // https://github.com/apache/paimon/blob/release-1.3.1/paimon-core/src/main/java/org/apache/paimon/catalog/CachingCatalog.java#L184-L197
            List<InternalRow> rows =
                    readRows(
                            catalog.getTable(
                                    Identifier.create(DATABASE, "ddl_schema_t")));
            assertEquals(1, rows.size());
            assertEquals("new-right", rows.get(0).getString(0).toString());
            assertEquals(2, rows.get(0).getInt(1));
            assertEquals("new-left", rows.get(0).getString(2).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void connectorDropRecreateMustRecomputeHashModeAndSourcePrimaryKeys()
            throws Exception {
        PaimonConfig config = config("ddl-hash-generation");
        config.setHashKey(false);
        Map<String, Object> persistedState = new ConcurrentHashMap<>();
        TapConnectorContext connectorContext = context(stateMap(persistedState));
        PaimonService service = service(config);
        try {
            Catalog catalog = catalog(service);
            createFixedNonPartitionedTable(catalog, "ddl_hash_t");
            TapTable simpleTable =
                    new TapTable("ddl_hash_t")
                            .add(new TapField("value", "STRING"))
                            .add(new TapField("id", "INT").primaryKeyPos(1));
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "ddl_hash_t",
                                    map("value", "without-hash", "id", 1))),
                    simpleTable,
                    connectorContext);

            service.dropTable("ddl_hash_t");
            config.setHashKey(true);
            createSyntheticHashFixedTable(catalog, "ddl_hash_t");
            TapTable syntheticTable = syntheticHashTapTable("ddl_hash_t", false);
            Map<String, Object> syntheticData = syntheticHashData("with-hash");
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert("ddl_hash_t", syntheticData)),
                    syntheticTable,
                    connectorContext);

            List<InternalRow> hashedRows =
                    readRows(
                            catalog.getTable(
                                    Identifier.create(DATABASE, "ddl_hash_t")));
            assertEquals(1, hashedRows.size());
            assertEquals(
                    service.toHash(syntheticTable.primaryKeys(true), syntheticData),
                    hashedRows.get(0).getString(1).toString());

            service.dropTable("ddl_hash_t");
            config.setHashKey(false);
            createFixedNonPartitionedTable(catalog, "ddl_hash_t");
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "ddl_hash_t",
                                    map("value", "without-hash-again", "id", 2))),
                    simpleTable,
                    connectorContext);

            // The two DDL boundaries must force false -> true -> false recomputation and replace
            // the six-field source PK dependency set with the recreated table's single id key.
            assertEquals(
                    Boolean.FALSE,
                    derivedCache(service, "computeHashKey").get("ddl_hash_t"));
            Object cachedPrimaryKeys =
                    derivedCache(service, "primaryKeyMap").get("ddl_hash_t");
            assertTrue(cachedPrimaryKeys instanceof java.util.Collection);
            assertEquals(
                    Collections.singletonList("id"),
                    new ArrayList<>((java.util.Collection<?>) cachedPrimaryKeys));
            List<InternalRow> plainRows =
                    readRows(
                            catalog.getTable(
                                    Identifier.create(DATABASE, "ddl_hash_t")));
            assertEquals(1, plainRows.size());
            assertEquals(2, plainRows.get(0).getInt(0));
            assertEquals(
                    "without-hash-again",
                    plainRows.get(0).getString(1).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void keyDynamicDeduplicateBatchMustRejectLaterSparseUpdateWithoutSnapshotAdvance()
            throws Exception {
        PaimonConfig config = config("key-deduplicate-sparse-batch");
        Map<String, Object> persistedState = new ConcurrentHashMap<>();
        TapTable tapTable =
                new TapTable("key_sparse_batch_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService service = service(config);
        boolean fenced = false;
        try {
            createKeyDynamicTable(catalog(service), "key_sparse_batch_t");
            TapConnectorContext connectorContext = context(stateMap(persistedState));
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "key_sparse_batch_t",
                                    map("value", "old", "id", 10, "pt", 1))),
                    tapTable,
                    connectorContext);
            FileStoreTable target =
                    (FileStoreTable)
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "key_sparse_batch_t"));
            Long snapshotBeforeFailure =
                    target.snapshotManager().latestSnapshotIdFromFileSystem();
            Map<String, Object> stateBeforeFailure = new LinkedHashMap<>(persistedState);

            // Paimon 1.3.1 DeduplicateMergeFunction#add treats each UPDATE_AFTER as the latest
            // complete value. Batch preflight must catch the later sparse image before the
            // earlier complete partition move reaches the KEY_DYNAMIC writer.
            // Source:
            // https://github.com/apache/paimon/blob/release-1.3.1/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/DeduplicateMergeFunction.java#L27-L48
            PaimonFatalWriteException failure =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    service.writeRecords(
                                            java.util.Arrays.asList(
                                                    cdcUpdateAfter(
                                                            "key_sparse_batch_t",
                                                            map(
                                                                    "value",
                                                                    "would-move",
                                                                    "id",
                                                                    10,
                                                                    "pt",
                                                                    2)),
                                                    cdcUpdateAfter(
                                                            "key_sparse_batch_t",
                                                            map("id", 10, "pt", 3))),
                                            tapTable,
                                            connectorContext));
            fenced = true;

            assertTrue(
                    failure.getMessage()
                            .contains(
                                    "PAIMON_DEDUPLICATE_INCOMPLETE_UPDATE_AFTER"));
            assertTrue(failure.getMessage().contains("missingFields=[value]"));
            assertEquals(
                    snapshotBeforeFailure,
                    target.snapshotManager().latestSnapshotIdFromFileSystem());
            assertEquals(stateBeforeFailure, persistedState);
            List<InternalRow> rows = readRows(target);
            assertEquals(1, rows.size());
            assertEquals(1, rows.get(0).getInt(0));
            assertEquals("old", rows.get(0).getString(2).toString());
        } finally {
            if (fenced) {
                assertThrows(PaimonFatalWriteException.class, service::close);
            } else {
                service.close();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void emptyNodeSettingsKeepDeduplicateCompletenessCheck(boolean nullNode, boolean metrics)
            throws Throwable {
        String name = "sparse_update";
        TapConnectorContext context = context(stateMap());
        when(context.getConnectionConfig()).thenReturn(DataMap.create()
                .kv("warehouse", tempDir.resolve("warehouse").toString())
                .kv("diskTmpDir", tempDir.resolve("spill").toString())
                .kv("database", DATABASE).kv("enableMetrics", metrics)
                .kv("batchAccumulationSize", 0).kv("commitIntervalMs", 0)
                .kv("enableAsyncCommit", false));
        when(context.getNodeConfig()).thenReturn(nullNode ? null : DataMap.create());
        when(context.getTableNodeConfig()).thenReturn(Map.of(name, DataMap.create()
                .kv("enableMetrics", metrics)
                .kv("enableDeduplicateUpdateAfterCompletenessCheck", false)));
        PaimonConnector connector = new PaimonConnector();
        boolean fenced = false;
        try {
            connector.onStart(context);
            Field field = PaimonConnector.class.getDeclaredField("paimonService");
            field.setAccessible(true);
            PaimonService service = (PaimonService) field.get(connector);
            Catalog catalog = catalog(service);
            catalog.createDatabase(DATABASE, true);
            createHashDynamicTable(catalog, name);
            TapTable table = new TapTable(name)
                    .add(new TapField("id", "INT").primaryKeyPos(1))
                    .add(new TapField("value", "STRING"));
            service.writeRecords(List.of(cdcInsert(name, map("id", 10, "value", "old"))), table, context);
            PaimonTableWriteContext writer = (PaimonTableWriteContext)
                    derivedCache(service, "tableWriteContexts").get(DATABASE + "." + name);
            assertEquals(metrics, writer.metrics() != null);
            PaimonFatalWriteException failure = assertThrows(PaimonFatalWriteException.class, () ->
                    service.writeRecords(List.of(cdcUpdateAfter(name, map("id", 10))), table, context));
            fenced = true;
            assertTrue(failure.getMessage().contains("PAIMON_DEDUPLICATE_INCOMPLETE_UPDATE_AFTER"));
            List<InternalRow> rows = readRows(catalog.getTable(Identifier.create(DATABASE, name)));
            assertEquals(1, rows.size());
            assertEquals("old", rows.get(0).getString(1).toString());
        } finally {
            if (fenced) {
                assertThrows(PaimonFatalWriteException.class, () -> connector.onStop(context));
            } else {
                connector.onStop(context);
            }
        }
    }

    @Test
    void deduplicateSparseUpdateShouldRespectTableConfig() throws Exception {
        String tableName = "key_sparse_toggle_off_t";
        PaimonConfig config = config("key-deduplicate-completeness-disabled");
        config.setTableConfig(Collections.singletonMap(
                tableName,
                DataMap.create().kv("enableDeduplicateUpdateAfterCompletenessCheck", false)));
        TapTable tapTable =
                new TapTable(tableName)
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService service = service(config);
        try {
            createKeyDynamicTable(catalog(service), tableName);
            TapConnectorContext connectorContext = context(stateMap());
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(tableName, map("value", "old", "id", 10, "pt", 1))),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdateAfter(tableName, map("id", 10, "pt", 1))),
                    tapTable,
                    connectorContext);

            List<InternalRow> rows =
                    readRows(
                            catalog(service).getTable(Identifier.create(DATABASE, tableName)));
            assertEquals(1, rows.size());
            assertEquals(1, rows.get(0).getInt(0));
            assertEquals(10, rows.get(0).getInt(1));
            assertNull(
                    rows.get(0).getString(2),
                    "disabled completeness validation must follow normal Deduplicate write semantics");
        } finally {
            service.close();
        }
    }

    @Test
    void keyDynamicRowKindFieldAfterOnlyUpdateMustRetractOldPartition() throws Exception {
        PaimonConfig config = config("key-row-kind-service");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable =
                new TapTable("key_row_kind_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService service = service(config);
        try {
            createKeyDynamicRowKindTable(catalog(service), "key_row_kind_t");
            TapConnectorContext connectorContext = context(stateMap);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "key_row_kind_t",
                                    map("value", "old", "id", 10, "pt", 1))),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdateAfter(
                                    "key_row_kind_t",
                                    map("value", "new", "id", 10, "pt", 2))),
                    tapTable,
                    connectorContext);

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "key_row_kind_t")));
            assertEquals(1, rows.size());
            assertEquals(2, rows.get(0).getInt(0));
            assertEquals(10, rows.get(0).getInt(1));
            assertEquals("new", rows.get(0).getString(2).toString());
            assertEquals("+U", rows.get(0).getString(3).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void keyDynamicCompleteCdcDeleteAndReinsertShouldRemainUnique() throws Exception {
        PaimonConfig config = config("key-complete-cdc-service");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable =
                new TapTable("key_complete_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService service = service(config);
        try {
            createKeyDynamicTable(catalog(service), "key_complete_t");
            TapConnectorContext connectorContext = context(stateMap);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "key_complete_t",
                                    map("value", "old", "id", 10, "pt", 1))),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate(
                                    "key_complete_t",
                                    map("value", "old", "id", 10, "pt", 1),
                                    map("value", "moved", "id", 10, "pt", 2))),
                    tapTable,
                    connectorContext);

            List<InternalRow> moved =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(DATABASE, "key_complete_t")));
            assertEquals(1, moved.size());
            assertEquals(2, moved.get(0).getInt(0));
            assertEquals("moved", moved.get(0).getString(2).toString());

            service.writeRecords(
                    Collections.singletonList(
                            cdcDelete(
                                    "key_complete_t",
                                    map("value", "moved", "id", 10, "pt", 2))),
                    tapTable,
                    connectorContext);
            assertEquals(
                    0,
                    readRows(
                                    catalog(service)
                                            .getTable(
                                                    Identifier.create(
                                                            DATABASE, "key_complete_t")))
                            .size());

            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "key_complete_t",
                                    map("value", "reinserted", "id", 10, "pt", 3))),
                    tapTable,
                    connectorContext);
            List<InternalRow> reinserted =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(DATABASE, "key_complete_t")));
            assertEquals(1, reinserted.size());
            assertEquals(3, reinserted.get(0).getInt(0));
            assertEquals(10, reinserted.get(0).getInt(1));
            assertEquals("reinserted", reinserted.get(0).getString(2).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void fixedCompleteCrossPartitionUpdateMustLeaveOnlyNewPartition() throws Exception {
        PaimonConfig config = config("fixed-complete-contract");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable =
                new TapTable("fixed_complete_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService service = service(config);
        try {
            createFixedCrossPartitionTable(catalog(service), "fixed_complete_t", false);
            TapConnectorContext connectorContext = context(stateMap);
            Map<String, Object> before = map("value", "old", "id", 1, "pt", 1);
            Map<String, Object> after = map("value", "new", "id", 1, "pt", 2);
            service.writeRecords(
                    Collections.singletonList(cdcInsert("fixed_complete_t", before)),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate("fixed_complete_t", before, after)),
                    tapTable,
                    connectorContext);

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "fixed_complete_t")));
            assertEquals(1, rows.size());
            assertEquals(2, rows.get(0).getInt(0));
            assertEquals(1, rows.get(0).getInt(1));
            assertEquals("new", rows.get(0).getString(2).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void fixedNonPartitionedAfterOnlyUpdateMustPreserveExistingBehavior() throws Exception {
        PaimonConfig config = config("fixed-non-partitioned-optional");
        TapTable tapTable =
                new TapTable("fixed_non_partitioned_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1));
        PaimonService service = service(config);
        try {
            createFixedNonPartitionedTable(catalog(service), "fixed_non_partitioned_t");
            TapConnectorContext connectorContext = context(stateMap());
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "fixed_non_partitioned_t",
                                    map("value", "old", "id", 1))),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdateAfter(
                                    "fixed_non_partitioned_t",
                                    map("value", "new", "id", 1))),
                    tapTable,
                    connectorContext);

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "fixed_non_partitioned_t")));
            assertEquals(1, rows.size());
            assertEquals(1, rows.get(0).getInt(0));
            assertEquals("new", rows.get(0).getString(1).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void fullChangelogInsertAndDeleteMustRejectPartialImagesWithoutSnapshotAdvance()
            throws Exception {
        PaimonConfig config = config("fixed-insert-delete-contract");
        KVMap<Object> stateMap = stateMap();
        TapTable insertTable =
                new TapTable("fixed_partial_insert_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService insertService = service(config);
        try {
            createFixedCrossPartitionTable(
                    catalog(insertService), "fixed_partial_insert_t", false);
            FileStoreTable target =
                    (FileStoreTable)
                            catalog(insertService)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "fixed_partial_insert_t"));

            PaimonFatalWriteException failure =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    insertService.writeRecords(
                                            Collections.singletonList(
                                                    cdcInsert(
                                                            "fixed_partial_insert_t",
                                                            map("id", 1, "pt", 1))),
                                            insertTable,
                                            context(stateMap)));
            assertTrue(failure.getMessage().contains("PAIMON_INCOMPLETE_AFTER_IMAGE"));
            assertTrue(failure.getMessage().contains("value"));
            assertNull(target.snapshotManager().latestSnapshotIdFromFileSystem());
        } finally {
            assertThrows(PaimonFatalWriteException.class, insertService::close);
        }

        TapTable deleteTable =
                new TapTable("fixed_partial_delete_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));
        PaimonService deleteService = service(config);
        try {
            createFixedCrossPartitionTable(
                    catalog(deleteService), "fixed_partial_delete_t", false);
            TapConnectorContext connectorContext = context(stateMap);
            deleteService.writeRecords(
                    Collections.singletonList(
                            cdcInsert(
                                    "fixed_partial_delete_t",
                                    map("value", "old", "id", 1, "pt", 1))),
                    deleteTable,
                    connectorContext);
            FileStoreTable target =
                    (FileStoreTable)
                            catalog(deleteService)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "fixed_partial_delete_t"));
            Long snapshotBeforeFailure = target.snapshotManager().latestSnapshotIdFromFileSystem();

            PaimonFatalWriteException failure =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    deleteService.writeRecords(
                                            Collections.singletonList(
                                                    cdcDelete(
                                                            "fixed_partial_delete_t",
                                                            map("id", 1))),
                                            deleteTable,
                                            connectorContext));
            assertTrue(failure.getMessage().contains("PAIMON_INCOMPLETE_BEFORE_IMAGE"));
            assertEquals(
                    snapshotBeforeFailure,
                    target.snapshotManager().latestSnapshotIdFromFileSystem());
            assertEquals(1, readRows(target).size());
        } finally {
            assertThrows(PaimonFatalWriteException.class, deleteService::close);
        }
    }

    @Test
    void postponeCompleteCrossPartitionUpdateMustCommitBothRetractAndAddPartitions()
            throws Exception {
        PaimonConfig config = config("postpone-complete-contract");
        TapTable tapTable =
                new TapTable("postpone_complete_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));
        PaimonService service = service(config);
        try {
            createPostponeCrossPartitionTable(catalog(service), "postpone_complete_t");
            TapConnectorContext connectorContext = context(stateMap());
            Map<String, Object> before = map("value", "old", "id", 1, "pt", 1);
            Map<String, Object> after = map("value", "new", "id", 1, "pt", 2);
            service.writeRecords(
                    Collections.singletonList(cdcInsert("postpone_complete_t", before)),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate("postpone_complete_t", before, after)),
                    tapTable,
                    connectorContext);

            FileStoreTable target =
                    (FileStoreTable)
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "postpone_complete_t"));
            Snapshot snapshot =
                    target.latestSnapshot()
                            .orElseThrow(() -> new AssertionError("Missing update snapshot"));
            List<ManifestEntry> entries = new ArrayList<>();
            for (ManifestFileMeta manifest :
                    target.manifestListReader().read(snapshot.deltaManifestList())) {
                entries.addAll(target.manifestFileReader().read(manifest.fileName()));
            }
            java.util.Set<Integer> updatedPartitions = new LinkedHashSet<>();
            for (ManifestEntry entry : entries) {
                assertEquals(BucketMode.POSTPONE_BUCKET, entry.bucket());
                updatedPartitions.add(entry.partition().getInt(0));
            }
            assertEquals(
                    new LinkedHashSet<>(java.util.Arrays.asList(1, 2)),
                    updatedPartitions);
        } finally {
            service.close();
        }
    }

    @Test
    void keyDynamicInputChangelogCompleteUpdateMustKeepRetractAndAdd() throws Exception {
        PaimonConfig config = config("key-input-complete-contract");
        TapTable tapTable =
                new TapTable("key_input_complete_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1))
                        .add(new TapField("pt", "INT"));

        PaimonService service = service(config);
        try {
            createKeyDynamicInputTable(catalog(service), "key_input_complete_t");
            TapConnectorContext connectorContext = context(stateMap());
            Map<String, Object> before = map("value", "old", "id", 1, "pt", 1);
            Map<String, Object> after = map("value", "new", "id", 1, "pt", 2);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert("key_input_complete_t", before)),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate("key_input_complete_t", before, after)),
                    tapTable,
                    connectorContext);

            FileStoreTable target =
                    (FileStoreTable)
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "key_input_complete_t"));
            List<InternalRow> currentRows = readRows(target);
            assertEquals(1, currentRows.size());
            assertEquals(2, currentRows.get(0).getInt(0));
            assertEquals("new", currentRows.get(0).getString(2).toString());

            List<InternalRow> changelogRows = readLatestChangelogRows(target);
            assertTrue(
                    changelogRows.stream()
                            .anyMatch(
                                    row ->
                                            row.getRowKind() == RowKind.UPDATE_BEFORE
                                                    && row.getInt(0) == 1));
            assertTrue(
                    changelogRows.stream()
                            .anyMatch(
                                    row ->
                                            row.getRowKind() == RowKind.UPDATE_AFTER
                                                    && row.getInt(0) == 2));
        } finally {
            service.close();
        }
    }

    @Test
    void inputChangelogRowKindFieldMustBeConnectorControlled() throws Exception {
        PaimonConfig config = config("row-kind-contract");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable =
                new TapTable("row_kind_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1));

        PaimonService service = service(config);
        try {
            createInputRowKindTable(catalog(service), "row_kind_t");
            TapConnectorContext connectorContext = context(stateMap);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert("row_kind_t", map("value", "old", "id", 1))),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate(
                                    "row_kind_t",
                                    map("value", "old", "id", 1),
                                    map("value", "new", "id", 1))),
                    tapTable,
                    connectorContext);

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(DATABASE, "row_kind_t")));
            assertEquals(1, rows.size());
            assertEquals("new", rows.get(0).getString(1).toString());
            assertEquals("+U", rows.get(0).getString(2).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void primaryKeyChangeMustWriteDeleteAndInsertRowKindFields() throws Exception {
        PaimonConfig config = config("row-kind-primary-key-change");
        config.setEnablePrimaryKeyUpdate(true);
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable =
                new TapTable("row_kind_pk_change_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1));

        PaimonService service = service(config);
        try {
            createInputRowKindTable(catalog(service), "row_kind_pk_change_t");
            TapConnectorContext connectorContext = context(stateMap);
            Map<String, Object> before = map("value", "old", "id", 1);
            Map<String, Object> after = map("value", "new", "id", 2);
            service.writeRecords(
                    Collections.singletonList(
                            cdcInsert("row_kind_pk_change_t", before)),
                    tapTable,
                    connectorContext);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdate("row_kind_pk_change_t", before, after)),
                    tapTable,
                    connectorContext);

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(
                                            Identifier.create(
                                                    DATABASE, "row_kind_pk_change_t")));
            assertEquals(1, rows.size());
            assertEquals(2, rows.get(0).getInt(0));
            assertEquals("new", rows.get(0).getString(1).toString());
            assertEquals("+I", rows.get(0).getString(2).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void inputChangelogSyntheticHashMustValidateOriginalBusinessKeys() throws Exception {
        PaimonConfig config = config("synthetic-input-contract");
        config.setHashKey(true);
        TapTable tapTable = syntheticHashTapTable("synthetic_input_t", false);
        PaimonService service = service(config);
        try {
            createSyntheticHashDynamicTable(catalog(service), "synthetic_input_t", true);
            TapConnectorContext connectorContext = context(stateMap());
            Map<String, Object> complete = syntheticHashData("complete");
            service.writeRecords(
                    Collections.singletonList(cdcInsert("synthetic_input_t", complete)),
                    tapTable,
                    connectorContext);
            FileStoreTable target =
                    (FileStoreTable)
                            catalog(service)
                                    .getTable(
                                            Identifier.create(DATABASE, "synthetic_input_t"));
            Long snapshotBeforeFailure = target.snapshotManager().latestSnapshotIdFromFileSystem();
            assertEquals(1, readRows(target).size());

            Map<String, Object> incomplete = syntheticHashData("incomplete");
            incomplete.remove("pk6");
            PaimonFatalWriteException failure =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    service.writeRecords(
                                            Collections.singletonList(
                                                    cdcInsert(
                                                            "synthetic_input_t", incomplete)),
                                            tapTable,
                                            connectorContext));
            assertTrue(failure.getMessage().contains("PAIMON_INCOMPLETE_AFTER_IMAGE"));
            assertTrue(failure.getMessage().contains("pk6"));
            assertFalse(failure.getMessage().contains("incomplete"));
            assertEquals(
                    snapshotBeforeFailure,
                    target.snapshotManager().latestSnapshotIdFromFileSystem());
            assertEquals(1, readRows(target).size());
        } finally {
            assertThrows(PaimonFatalWriteException.class, service::close);
        }
    }

    @Test
    void hashDynamicContractConflictMustFailBeforeRocksDbPreflightOrStateMutation()
            throws Exception {
        PaimonConfig config = config("hash-contract-preflight-order");
        Map<String, Object> persistedState = new ConcurrentHashMap<>();
        KVMap<Object> stateMap = stateMap(persistedState);
        TapTable tapTable =
                new TapTable("hash_contract_conflict_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT").primaryKeyPos(1));

        PaimonService service = service(config);
        try {
            createHashDynamicContractConflictTable(
                    catalog(service), "hash_contract_conflict_t");

            PaimonFatalWriteException thrown =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    service.writeRecords(
                                            Collections.singletonList(
                                                    cdcInsert(
                                                            "hash_contract_conflict_t",
                                                            map("value", "v", "id", 1))),
                                            tapTable,
                                            context(stateMap)));
            assertTrue(thrown.getMessage().contains("PAIMON_RETRACT_FILTER_CONFLICT"));
            assertTrue(persistedState.isEmpty());

            createFixedCrossPartitionTable(catalog(service), "other_legal_t", false);
            TapTable otherTable =
                    new TapTable("other_legal_t")
                            .add(new TapField("value", "STRING"))
                            .add(new TapField("id", "INT").primaryKeyPos(1))
                            .add(new TapField("pt", "INT"));

            PaimonFatalWriteException fenced =
                    assertThrows(
                            PaimonFatalWriteException.class,
                            () ->
                                    service.writeRecords(
                                            Collections.singletonList(
                                                    cdcInsert(
                                                            "other_legal_t",
                                                            map(
                                                                    "value",
                                                                    "v2",
                                                                    "id",
                                                                    2,
                                                                    "pt",
                                                                    1))),
                                            otherTable,
                                            context(stateMap)));
            assertSame(thrown, fenced);
        } finally {
            assertThrows(PaimonFatalWriteException.class, service::close);
        }
    }

    @Test
    void bucketUnawareAfterOnlyUpdateShouldAppendThroughRealService() throws Exception {
        PaimonConfig config = config("append-after-only-service");
        KVMap<Object> stateMap = stateMap();
        TapTable tapTable =
                new TapTable("append_t")
                        .add(new TapField("value", "STRING"))
                        .add(new TapField("id", "INT"));

        PaimonService service = service(config);
        try {
            createAppendOnlyTable(catalog(service), "append_t", false);
            service.writeRecords(
                    Collections.singletonList(
                            cdcUpdateAfter("append_t", map("value", "after", "id", 1))),
                    tapTable,
                    context(stateMap));

            List<InternalRow> rows =
                    readRows(
                            catalog(service)
                                    .getTable(Identifier.create(DATABASE, "append_t")));
            assertEquals(1, rows.size());
            assertEquals(1, rows.get(0).getInt(0));
            assertEquals("after", rows.get(0).getString(1).toString());
        } finally {
            service.close();
        }
    }

    @Test
    void bucketUnawareRetractsShouldRemainControlledByPaimonOptions() throws Exception {
        PaimonConfig config = config("append-retract-service");
        KVMap<Object> stateMap = stateMap();
        TapTable defaultTable =
                new TapTable("append_default")
                        .add(new TapField("id", "INT"))
                        .add(new TapField("value", "STRING"));
        TapTable ignoreTable =
                new TapTable("append_ignore")
                        .add(new TapField("id", "INT"))
                        .add(new TapField("value", "STRING"));

        PaimonService defaultService = service(config);
        try {
            createAppendOnlyTable(catalog(defaultService), "append_default", false);
            Exception rejected =
                    assertThrows(
                            Exception.class,
                            () ->
                                    defaultService.writeRecords(
                                            Collections.singletonList(
                                                    cdcDelete(
                                                            "append_default",
                                                            map("id", 1, "value", "delete"))),
                                            defaultTable,
                                            context(stateMap)));
            assertTrue(containsMessage(rejected, "Append only writer can not accept"));
        } finally {
            IllegalStateException closeFailure =
                    assertThrows(IllegalStateException.class, defaultService::close);
            assertTrue(containsMessage(closeFailure, "Append only writer can not accept"));
        }

        // An ingress write error intentionally fences a service instance. A restarted instance
        // must still honor Paimon's table-level retract filters rather than connector rewriting.
        PaimonService ignoreService = service(config);
        try {
            createAppendOnlyTable(catalog(ignoreService), "append_ignore", true);
            ignoreService.writeRecords(
                    Collections.singletonList(
                            cdcInsert("append_ignore", map("id", 1, "value", "v1"))),
                    ignoreTable,
                    context(stateMap));
            ignoreService.writeRecords(
                    Collections.singletonList(
                            cdcUpdate(
                                    "append_ignore",
                                    map("id", 1, "value", "v1"),
                                    map("id", 1, "value", "v2"))),
                    ignoreTable,
                    context(stateMap));
            ignoreService.writeRecords(
                    Collections.singletonList(
                            cdcDelete("append_ignore", map("id", 1, "value", "v2"))),
                    ignoreTable,
                    context(stateMap));

            List<InternalRow> rows =
                    readRows(
                            catalog(ignoreService)
                                    .getTable(Identifier.create(DATABASE, "append_ignore")));
            assertEquals(2, rows.size());
            assertTrue(
                    rows.stream()
                            .anyMatch(row -> "v1".equals(row.getString(1).toString())));
            assertTrue(
                    rows.stream()
                            .anyMatch(row -> "v2".equals(row.getString(1).toString())));
        } finally {
            ignoreService.close();
        }
    }

    private PaimonConfig config(String name) throws Exception {
        java.nio.file.Path warehouse = Files.createDirectories(tempDir.resolve(name).resolve("warehouse"));
        java.nio.file.Path spill = Files.createDirectories(tempDir.resolve(name).resolve("spill"));
        PaimonConfig config = new PaimonConfig();
        config.setWarehouse(warehouse.toString());
        config.setStorageType("local");
        config.setDatabase(DATABASE);
        config.setDiskTmpDir(spill.toString());
        config.setBatchAccumulationSize(0);
        config.setCommitIntervalMs(0);
        config.setEnableAsyncCommit(false);
        config.setWriteBufferSize(8);
        return config;
    }

    private PaimonService service(PaimonConfig config) throws Exception {
        PaimonService service = new PaimonService(config, mock(Log.class));
        service.init();
        catalog(service).createDatabase(DATABASE, true);
        return service;
    }

    private void createHashDynamicTable(Catalog catalog, String tableName) throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .option("bucket", "-1")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createHashDynamicContractConflictTable(Catalog catalog, String tableName)
            throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .option("bucket", "-1")
                        .option("changelog-producer", "input")
                        .option("ignore-update-before", "true")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createKeyDynamicTable(Catalog catalog, String tableName) throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("id")
                        .option("bucket", "-1")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createKeyDynamicInputTable(Catalog catalog, String tableName) throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("id")
                        .option("bucket", "-1")
                        .option("changelog-producer", "input")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createKeyDynamicRowKindTable(Catalog catalog, String tableName)
            throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .column("rk", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("id")
                        .option("bucket", "-1")
                        .option("rowkind.field", "rk")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createFixedCrossPartitionTable(
            Catalog catalog, String tableName, boolean inputChangelog) throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("id")
                        .option("bucket", "2")
                        .option("write-buffer-size", "8mb");
        if (inputChangelog) {
            builder.option("changelog-producer", "input");
        }
        catalog.createTable(
                Identifier.create(DATABASE, tableName), builder.build(), false);
    }

    private void createPostponeCrossPartitionTable(Catalog catalog, String tableName)
            throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("id")
                        .option("bucket", "-2")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createFixedNonPartitionedTable(Catalog catalog, String tableName)
            throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .option("bucket", "2")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createFixedDefaultedTable(Catalog catalog, String tableName)
            throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        // Paimon 1.3.1 DataField#defaultValue is consumed by
                        // DefaultValueRow#create when TableWriteImpl is constructed.
                        // Sources:
                        // https://github.com/apache/paimon/blob/release-1.3.1/paimon-api/src/main/java/org/apache/paimon/types/DataField.java#L50-L91
                        // https://github.com/apache/paimon/blob/release-1.3.1/paimon-common/src/main/java/org/apache/paimon/casting/DefaultValueRow.java#L209-L228
                        .column("value", DataTypes.STRING(), null, "'fallback'")
                        .primaryKey("id")
                        .option("bucket", "2")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createFixedSchemaOrderTable(
            Catalog catalog, String tableName, boolean reordered) throws Exception {
        Schema.Builder builder = Schema.newBuilder();
        if (reordered) {
            builder.column("right_value", DataTypes.STRING())
                    .column("id", DataTypes.INT())
                    .column("left_value", DataTypes.STRING());
        } else {
            builder.column("id", DataTypes.INT())
                    .column("left_value", DataTypes.STRING())
                    .column("right_value", DataTypes.STRING());
        }
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                builder.primaryKey("id")
                        .option("bucket", "2")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createSyntheticHashFixedTable(Catalog catalog, String tableName)
            throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("value", DataTypes.STRING())
                        .column("_hash_key", DataTypes.VARCHAR(32));
        for (int i = 1; i <= 6; i++) {
            builder.column("pk" + i, DataTypes.INT());
        }
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                builder.primaryKey("_hash_key")
                        .option(PaimonSyntheticHashKey.VERSION_OPTION, PaimonSyntheticHashKey.VERSION)
                        .option("bucket", "2")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createInputRowKindTable(Catalog catalog, String tableName) throws Exception {
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .column("rk", DataTypes.STRING())
                        .primaryKey("id")
                        .option("bucket", "2")
                        .option("changelog-producer", "input")
                        .option("rowkind.field", "rk")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createSyntheticHashDynamicTable(Catalog catalog, String tableName)
            throws Exception {
        createSyntheticHashDynamicTable(catalog, tableName, false);
    }

    private void createSyntheticHashDynamicTable(
            Catalog catalog, String tableName, boolean inputChangelog) throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("value", DataTypes.STRING())
                        // Keep the synthetic key away from index 0 to verify name-based resolution.
                        .column("_hash_key", DataTypes.VARCHAR(32));
        for (int i = 1; i <= 6; i++) {
            builder.column("pk" + i, DataTypes.INT());
        }
        if (inputChangelog) {
            builder.option("changelog-producer", "input");
        }
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                builder.primaryKey("_hash_key")
                        .option(PaimonSyntheticHashKey.VERSION_OPTION, PaimonSyntheticHashKey.VERSION)
                        .option("bucket", "-1")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private void createSyntheticKeyDynamicTable(Catalog catalog, String tableName)
            throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .column("_hash_key", DataTypes.VARCHAR(32));
        for (int i = 1; i <= 6; i++) {
            builder.column("pk" + i, DataTypes.INT());
        }
        catalog.createTable(
                Identifier.create(DATABASE, tableName),
                builder.partitionKeys("pt")
                        .primaryKey("_hash_key")
                        .option(PaimonSyntheticHashKey.VERSION_OPTION, PaimonSyntheticHashKey.VERSION)
                        .option("bucket", "-1")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("write-buffer-size", "8mb")
                        .build(),
                false);
    }

    private TapTable syntheticHashTapTable(String tableName, boolean partitioned) {
        TapTable table = new TapTable(tableName).add(new TapField("value", "STRING"));
        for (int i = 1; i <= 6; i++) {
            table.add(new TapField("pk" + i, "INT").primaryKeyPos(i));
        }
        if (partitioned) {
            table.add(new TapField("pt", "INT"));
        }
        return table;
    }

    private Map<String, Object> syntheticHashData(String value) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("value", value);
        for (int i = 1; i <= 6; i++) {
            data.put("pk" + i, i);
        }
        return data;
    }

    private Map<String, Object> syntheticHashData(String value, Integer partition) {
        Map<String, Object> data = syntheticHashData(value);
        data.put("pt", partition);
        return data;
    }

    private void createAppendOnlyTable(
            Catalog catalog, String tableName, boolean ignoreRetracts) throws Exception {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .option("bucket", "-1")
                        .option("write-buffer-size", "8mb");
        if (ignoreRetracts) {
            builder.option("ignore-delete", "true").option("ignore-update-before", "true");
        }
        catalog.createTable(
                Identifier.create(DATABASE, tableName), builder.build(), false);
    }

    private TapInsertRecordEvent cdcInsert(String table, Map<String, Object> after) {
        TapInsertRecordEvent event = new TapInsertRecordEvent().init().table(table).after(after);
        event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        event.addInfo("nodeIds", Collections.singletonList("test-source"));
        return event;
    }

    private TapUpdateRecordEvent cdcUpdateAfter(String table, Map<String, Object> after) {
        TapUpdateRecordEvent event = new TapUpdateRecordEvent().init().table(table).after(after);
        event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        event.addInfo("nodeIds", Collections.singletonList("test-source"));
        return event;
    }

    private TapUpdateRecordEvent cdcUpdate(
            String table, Map<String, Object> before, Map<String, Object> after) {
        TapUpdateRecordEvent event =
                new TapUpdateRecordEvent()
                        .init()
                        .table(table)
                        .before(before)
                        .after(after);
        event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        event.addInfo("nodeIds", Collections.singletonList("test-source"));
        return event;
    }

    private TapDeleteRecordEvent cdcDelete(String table, Map<String, Object> before) {
        TapDeleteRecordEvent event =
                new TapDeleteRecordEvent().init().table(table).before(before);
        event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        event.addInfo("nodeIds", Collections.singletonList("test-source"));
        return event;
    }

    private TapConnectorContext context(KVMap<Object> stateMap) {
        TapConnectorContext context = mock(TapConnectorContext.class);
        when(context.getStateMap()).thenReturn(stateMap);
        when(context.getLog()).thenReturn(mock(Log.class));
        return context;
    }

    private Map<String, Object> map(Object... values) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < values.length; i += 2) {
            map.put((String) values[i], values[i + 1]);
        }
        return map;
    }

    private List<InternalRow> readRows(Table table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                     readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    InternalRow row;
                    while ((row = batch.next()) != null) {
                        rows.add(serializer.copy(row));
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        return rows;
    }

    private List<InternalRow> readLatestChangelogRows(FileStoreTable table) throws Exception {
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<InternalRow> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead()
                        .createReader(
                                new ArrayList<>(
                                        table.newSnapshotReader()
                                                .withMode(ScanMode.CHANGELOG)
                                                .read()
                                                .dataSplits()))) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    InternalRow row;
                    while ((row = batch.next()) != null) {
                        rows.add(serializer.copy(row));
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        return rows;
    }

    @SuppressWarnings("unchecked")
    private KVMap<Object> stateMap() {
        return stateMap(new ConcurrentHashMap<>());
    }

    @SuppressWarnings("unchecked")
    private KVMap<Object> stateMap(Map<String, Object> values) {
        KVMap<Object> stateMap = mock(KVMap.class);
        when(stateMap.get(anyString())).thenAnswer(
                invocation -> values.get(invocation.getArgument(0)));
        when(stateMap.putIfAbsent(anyString(), org.mockito.ArgumentMatchers.any()))
                .thenAnswer(invocation -> values.putIfAbsent(
                        invocation.getArgument(0), invocation.getArgument(1)));
        doAnswer(invocation -> {
            values.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(stateMap).put(anyString(), org.mockito.ArgumentMatchers.any());
        return stateMap;
    }

    private Catalog catalog(PaimonService service) throws Exception {
        Field field = PaimonService.class.getDeclaredField("catalog");
        field.setAccessible(true);
        return (Catalog) field.get(service);
    }

    private int tableWriteContextCount(PaimonService service) throws Exception {
        Field field = PaimonService.class.getDeclaredField("tableWriteContexts");
        field.setAccessible(true);
        return ((Map<?, ?>) field.get(service)).size();
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> derivedCache(PaimonService service, String fieldName)
            throws Exception {
        Field field = PaimonService.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (Map<String, Object>) field.get(service);
    }

    private boolean containsMessage(Throwable error, String text) {
        Throwable current = error;
        while (current != null) {
            if (current.getMessage() != null && current.getMessage().contains(text)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
