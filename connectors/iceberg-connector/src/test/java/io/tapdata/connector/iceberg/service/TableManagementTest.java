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
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableManagementTest {

    @Test
    void dottedIdentifiersKeepWritersAndCallbackBarriersSeparate(@TempDir Path dir) throws Exception {
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(dir, "a.b");
        catalog.namespaces().createNamespace(Namespace.of("a"));
        Schema schema = new Schema(List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get())), Set.of(1));
        Table first = TestFixtures.createTableWithVersion(
                catalog, "a.b", "c", schema, PartitionSpec.unpartitioned(), 2, Map.of());
        Table second = TestFixtures.createTableWithVersion(
                catalog, "a", "b.c", schema, PartitionSpec.unpartitioned(), 2, Map.of());
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String user = store.commitUser();
        MicroBatchCoordinator sharedCoordinator = new MicroBatchCoordinator(10, 60_000);
        TableCommitter sharedCommitter = new TableCommitter(new CommitPlanner(user), user);
        List<Object> callbacks = new ArrayList<>();
        IcebergService serviceAb = new IcebergService(
                TestFixtures.newTestConfig(dir, "a.b", 10, 60_000), catalog, store,
                sharedCommitter, sharedCoordinator, callbacks::add, null);
        IcebergService serviceA = new IcebergService(
                TestFixtures.newTestConfig(dir, "a", 10, 60_000), catalog, store,
                sharedCommitter, sharedCoordinator, callbacks::add, null);
        TapTable a = TestFixtures.simpleTapTable("c");
        TapTable b = TestFixtures.simpleTapTable("b.c");
        try {
            serviceAb.writeRecords(null, List.of(TestFixtures.cdcInsert(
                    "c", Map.of("id", 1L, "name", "first"), "lane", "1", 1L)), a);
            serviceA.writeRecords(null, List.of(TestFixtures.cdcInsert(
                    "b.c", Map.of("id", 2L, "name", "second"), "lane", "2", 2L)), b);

            serviceA.afterInitialSync(null, b);
            assertEquals(List.of(2L), TestFixtures.readAllRows(second).stream()
                    .map(row -> row.getField("id")).toList());
            assertTrue(TestFixtures.readAllRows(first).isEmpty());
            assertTrue(callbacks.isEmpty());
            serviceAb.afterInitialSync(null, a);
            assertEquals(List.of(1L), TestFixtures.readAllRows(first).stream()
                    .map(row -> row.getField("id")).toList());
            assertEquals(2, callbacks.size());
        } finally {
            serviceA.stop();
            serviceAb.stop();
        }
    }

    @Test
    void dottedTableNameRoundTripsThroughDiscoveryWriteClearAndDropInConfiguredNamespace(
            @TempDir Path dir) throws Exception {
        try (CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(dir, "db")) {
            catalog.namespaces().createNamespace(Namespace.of("orders"));
            Schema schema = new Schema(List.of(
                    Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "name", Types.StringType.get())), Set.of(1));

            Table siblingTable = TestFixtures.createTableWithVersion(
                    catalog, "orders", "v1", schema, PartitionSpec.unpartitioned(), 2, Map.of());

            // Seed sibling namespace table ("orders"."v1") with sentinel row that must NEVER be touched
            IcebergService siblingSeedSvc = new IcebergService(
                    TestFixtures.newTestConfig(dir, "orders", 1, 60_000),
                    catalog,
                    new CommitStateStore(new TestFixtures.MemoryKVMap()),
                    new TableCommitter(new CommitPlanner("seed"), "seed"),
                    new MicroBatchCoordinator(1, 60_000),
                    null,
                    null);
            siblingSeedSvc.writeRecords(
                    null,
                    List.of(TestFixtures.initialInsert("v1", Map.of("id", 999L, "name", "sentinel"))),
                    TestFixtures.simpleTapTable("v1"));
            siblingSeedSvc.afterInitialSync(null, TestFixtures.simpleTapTable("v1"));
            siblingSeedSvc.stop();

            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user = store.commitUser();
            IcebergService service = new IcebergService(
                    TestFixtures.newTestConfig(dir, "db", 10, 60_000),
                    catalog,
                    store,
                    new TableCommitter(new CommitPlanner(user), user),
                    new MicroBatchCoordinator(10, 60_000),
                    null,
                    null);
            try {
                // Create table with dotted literal name inside configured namespace "db"
                TapCreateTableEvent createEvent =
                        new TapCreateTableEvent().table(TestFixtures.simpleTapTable("orders.v1"));
                createEvent.setTableId("orders.v1");
                CreateTableOptions createdOpts = service.createTable(null, createEvent);
                assertFalse(createdOpts.getTableExists());
                assertTrue(catalog.catalog().tableExists(TableIdentifier.of(Namespace.of("db"), "orders.v1")));
                Table dbDotted = catalog.catalog().loadTable(TableIdentifier.of(Namespace.of("db"), "orders.v1"));

                List<TapTable> discovered = service.discoverTables(null);
                assertEquals(1, discovered.size());
                TapTable discoveredTable = discovered.get(0);
                assertEquals("orders.v1", discoveredTable.getName());
                assertEquals(1, service.discoverTables(List.of("orders.v1")).size());

                // Write using the discovered dotted table name
                service.writeRecords(
                        null,
                        List.of(TestFixtures.initialInsert("orders.v1", Map.of("id", 1L, "name", "target"))),
                        discoveredTable);
                service.afterInitialSync(null, discoveredTable);

                dbDotted.refresh();
                siblingTable.refresh();
                assertEquals(
                        List.of(1L),
                        TestFixtures.readAllRows(dbDotted).stream()
                                .map(r -> (Long) r.getField("id"))
                                .toList());
                assertEquals(
                        List.of(999L),
                        TestFixtures.readAllRows(siblingTable).stream()
                                .map(r -> (Long) r.getField("id"))
                                .toList());

                // Clear using the discovered dotted table name
                TapClearTableEvent clearEvent = new TapClearTableEvent();
                clearEvent.setTableId("orders.v1");
                service.clearTable(null, clearEvent);
                dbDotted.refresh();
                siblingTable.refresh();
                assertTrue(TestFixtures.readAllRows(dbDotted).isEmpty());
                assertEquals(
                        List.of(999L),
                        TestFixtures.readAllRows(siblingTable).stream()
                                .map(r -> (Long) r.getField("id"))
                                .toList());

                // Drop using the discovered dotted table name
                TapDropTableEvent dropEvent = new TapDropTableEvent();
                dropEvent.setTableId("orders.v1");
                service.dropTable(null, dropEvent);
                assertFalse(catalog.catalog().tableExists(TableIdentifier.of(Namespace.of("db"), "orders.v1")));
                assertTrue(catalog.catalog().tableExists(TableIdentifier.of(Namespace.of("orders"), "v1")));
                siblingTable.refresh();
                assertEquals(
                        List.of(999L),
                        TestFixtures.readAllRows(siblingTable).stream()
                                .map(r -> (Long) r.getField("id"))
                                .toList());
            } finally {
                service.stop();
            }
        }
    }

    @Test
    void createsMissingNamespaceAndTableWithConfiguredVersionPkPartitionAndProperties(
            @TempDir Path tempDir) throws Exception {
        // Catalog without pre-creating namespace "auto_ns"
        InMemoryCatalog raw = new InMemoryCatalog();
        raw.initialize(
                "test-in-memory-auto-ns",
                Map.of(CatalogProperties.WAREHOUSE_LOCATION, tempDir.toUri().toString()));
        CatalogHandle catalog = CatalogHandle.wrap(raw);

        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", "s3a://bucket/wh"); // verify object-storage auto-property
        conn.put("namespace", "auto_ns");
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("defaultFormatVersion", 3);
        Map<String, Object> tableCfg = new LinkedHashMap<>();
        tableCfg.put("formatVersion", 3);
        tableCfg.put("partitionSpec", List.of(Map.of("field", "dt", "transform", "days")));
        tableCfg.put("tableProperties", Map.of("write.target-file-size-bytes", "67108864"));
        IcebergConfig config = IcebergConfig.fromMaps(conn, node, Map.of("events", tableCfg));

        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        IcebergService service =
                new IcebergService(
                        config,
                        catalog,
                        stateStore,
                        new TableCommitter(new CommitPlanner(commitUser), commitUser),
                        new MicroBatchCoordinator(100, 60_000),
                        null,
                        null);

        TapTable tapTable = TestFixtures.datePartitionedTapTable("events");
        TapCreateTableEvent createEvent = new TapCreateTableEvent().table(tapTable);
        createEvent.setTableId("events");

        assertFalse(raw.namespaceExists(Namespace.of("auto_ns")));
        CreateTableOptions opts = service.createTable(null, createEvent);
        assertFalse(opts.getTableExists());
        assertTrue(raw.namespaceExists(Namespace.of("auto_ns")));

        TableIdentifier id = TableIdentifier.of("auto_ns", "events");
        Table created = catalog.catalog().loadTable(id);
        assertEquals(3, TableUtil.formatVersion(created));
        assertEquals(Set.of("id", "dt"), created.schema().identifierFieldNames());
        assertTrue(created.schema().findField("id").isRequired());
        assertTrue(created.schema().findField("dt").isRequired());
        assertEquals(1, created.spec().fields().size());
        assertEquals("day", created.spec().fields().get(0).transform().toString());
        assertEquals("true", created.properties().get(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED));
        assertEquals("100", created.properties().get(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX));
        assertEquals("true", created.properties().get(TableProperties.OBJECT_STORE_ENABLED));
        assertEquals("67108864", created.properties().get("write.target-file-size-bytes"));

        // Second createTable call reports tableExists=true and leaves properties/schema/spec/version unchanged
        CreateTableOptions existingOpts = service.createTable(null, createEvent);
        assertTrue(existingOpts.getTableExists());
        Table reloaded = catalog.catalog().loadTable(id);
        assertEquals(created.schema().asStruct(), reloaded.schema().asStruct());
        assertEquals(created.spec(), reloaded.spec());
        assertEquals(created.properties(), reloaded.properties());
        assertEquals(3, TableUtil.formatVersion(reloaded));
    }

    @Test
    void existingTablePreservesSchemaPartitionPropertiesAndFormatVersionOnWrite(
            @TempDir Path tempDir) throws Exception {
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 10, 60_000);
        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        IcebergService service =
                new IcebergService(
                        config,
                        catalog,
                        stateStore,
                        new TableCommitter(new CommitPlanner(commitUser), commitUser),
                        new MicroBatchCoordinator(10, 60_000),
                        null,
                        null);

        TapTable tapTable = TestFixtures.simpleTapTable("existing_v2");
        TableIdentifier id = TableIdentifier.of("db", "existing_v2");
        Table preCreated = createTable(catalog, config, tapTable, 2, Collections.emptyList());
        preCreated.updateProperties().set("custom.keep", "yes").commit();
        Schema origSchema = preCreated.schema();
        int origVersion = TableUtil.formatVersion(preCreated);

        List<TapRecordEvent> batch = new ArrayList<>();
        batch.add(TestFixtures.initialInsert("existing_v2", Map.of("id", 1L, "name", "alice")));
        service.writeRecords(null, batch, tapTable);
        service.afterInitialSync(null, tapTable);

        Table after = catalog.catalog().loadTable(id);
        after.refresh();
        assertEquals(origVersion, TableUtil.formatVersion(after));
        assertEquals(origSchema.asStruct(), after.schema().asStruct());
        assertEquals("yes", after.properties().get("custom.keep"));
        assertEquals(1, TestFixtures.readAllRows(after).size());
        service.stop();
    }

    @Test
    void clearTableEmptiesV1V2V3PartitionedAndUnpartitionedWhileKeepingSchema(
            @TempDir Path tempDir) throws Exception {
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 10, 60_000);
        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        IcebergService service =
                new IcebergService(
                        config,
                        catalog,
                        stateStore,
                        new TableCommitter(new CommitPlanner(commitUser), commitUser),
                        new MicroBatchCoordinator(10, 60_000),
                        null,
                        null);

        for (int version : new int[] {1, 2, 3}) {
            // (a) Partitioned table with committed rows
            String name = "part_v" + version;
            TableIdentifier id = TableIdentifier.of("db", name);
            TapTable tapTable = TestFixtures.datePartitionedTapTable(name);
            Table tbl =
                    createTable(
                            catalog,
                            config,
                            tapTable,
                            version,
                            List.of(
                                    new io.tapdata.connector.iceberg.config.TableSettings.PartitionFieldSpec(
                                            "dt", "days", null)));

            List<TapRecordEvent> batch =
                    List.of(
                            TestFixtures.initialInsert(
                                    name, Map.of("id", 1L, "dt", LocalDate.of(2026, 1, 1), "name", "a")),
                            TestFixtures.initialInsert(
                                    name, Map.of("id", 2L, "dt", LocalDate.of(2026, 1, 2), "name", "b")));
            service.writeRecords(null, batch, tapTable);
            service.afterInitialSync(null, tapTable);
            assertEquals(2, TestFixtures.readAllRows(tbl).size());

            TapClearTableEvent clearEvent = new TapClearTableEvent();
            clearEvent.setTableId(name);
            service.clearTable(null, clearEvent);

            Table reloaded = catalog.catalog().loadTable(id);
            reloaded.refresh();
            List<Record> rows = TestFixtures.readAllRows(reloaded);
            assertEquals(0, rows.size(), "clearTable must empty all rows for partitioned V" + version);
            assertEquals(version, TableUtil.formatVersion(reloaded));
            assertEquals(tbl.schema().asStruct(), reloaded.schema().asStruct());
            assertEquals(tbl.spec(), reloaded.spec());

            // Verify post-clear write succeeds
            service.writeRecords(
                    null,
                    List.of(
                            TestFixtures.initialInsert(
                                    name, Map.of("id", 9L, "dt", LocalDate.of(2026, 2, 1), "name", "after-clear"))),
                    tapTable);
            service.afterInitialSync(null, tapTable);
            List<Record> afterRewrite = TestFixtures.readAllRows(reloaded);
            assertEquals(1, afterRewrite.size());
            assertEquals("after-clear", afterRewrite.get(0).getField("name"));

            // (b) Unpartitioned table with committed CDC delete files / V3 Puffin DV
            String unpartName = "unpart_v" + version;
            TapTable unpartTap = TestFixtures.simpleTapTable(unpartName);
            Table unpartTbl = createTable(catalog, config, unpartTap, version, Collections.emptyList());
            IcebergService cdcSvc =
                    new IcebergService(
                            TestFixtures.newTestConfig(tempDir, "db", 2, 60_000),
                            catalog,
                            new CommitStateStore(new TestFixtures.MemoryKVMap()),
                            new TableCommitter(new CommitPlanner("clr-" + version), "clr-" + version),
                            new MicroBatchCoordinator(2, 60_000),
                            o -> {},
                            null);
            cdcSvc.writeRecords(
                    null,
                    List.of(
                            TestFixtures.cdcInsert(unpartName, Map.of("id", 1L, "name", "v1"), "lane-1", "o1", 1L),
                            TestFixtures.cdcUpdate(
                                    unpartName,
                                    Map.of("id", 1L, "name", "v1"),
                                    Map.of("id", 1L, "name", "v2"),
                                    "lane-1",
                                    "o2",
                                    2L)),
                    unpartTap);
            TapClearTableEvent clearUnpart = new TapClearTableEvent();
            clearUnpart.setTableId(unpartName);
            cdcSvc.clearTable(null, clearUnpart);
            unpartTbl.refresh();
            assertEquals(0, TestFixtures.readAllRows(unpartTbl).size());
            assertEquals("0", unpartTbl.currentSnapshot().summary().get("total-delete-files"));
            cdcSvc.stop();
        }
        service.stop();
    }

    @Test
    void discoverTablesAndTableCountReturnEmptyWhenNamespaceDoesNotExistYet(@TempDir Path tempDir)
            throws Exception {
        io.tapdata.connector.iceberg.catalog.CatalogConfig cc =
                new io.tapdata.connector.iceberg.catalog.CatalogConfig(
                        "hadoop",
                        tempDir.toUri().toString(),
                        "brand_new_ns",
                        null,
                        true,
                        null,
                        null,
                        null,
                        null,
                        true,
                        false,
                        io.tapdata.connector.iceberg.exception.SecretRedactor.empty());
        try (CatalogHandle freshCatalog =
                new io.tapdata.connector.iceberg.catalog.HadoopCatalogProvider().create(cc)) {
            IcebergConfig cfg = TestFixtures.newTestConfig(tempDir, "brand_new_ns", 10, 60_000);
            CommitStateStore st = new CommitStateStore(new TestFixtures.MemoryKVMap());
            IcebergService svc =
                    new IcebergService(
                            cfg,
                            freshCatalog,
                            st,
                            new TableCommitter(new CommitPlanner(st.commitUser()), st.commitUser()),
                            new MicroBatchCoordinator(10, 60_000),
                            null,
                            null);
            assertEquals(0, svc.tableCount());
            assertTrue(svc.discoverTables(null).isEmpty());
            svc.stop();
        }
    }

    @Test
    void dropTablePurgesDataFilesAndClearsState(@TempDir Path tempDir) throws Exception {
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 10, 60_000);
        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        IcebergService service =
                new IcebergService(
                        config,
                        catalog,
                        stateStore,
                        new TableCommitter(new CommitPlanner(commitUser), commitUser),
                        new MicroBatchCoordinator(10, 60_000),
                        null,
                        null);

        TableIdentifier id = TableIdentifier.of("db", "to_drop");
        TapTable tapTable = TestFixtures.simpleTapTable("to_drop");
        Table tbl = createTable(catalog, config, tapTable, 2, Collections.emptyList());

        service.writeRecords(
                null,
                List.of(TestFixtures.initialInsert("to_drop", Map.of("id", 1L, "name", "x"))),
                tapTable);
        service.afterInitialSync(null, tapTable);

        Path dataDir = Path.of(java.net.URI.create(tbl.location())).resolve("data");
        assertTrue(Files.exists(dataDir));
        long parquetBefore =
                Files.walk(dataDir).filter(p -> p.toString().endsWith(TestFixtures.DATA_FILE_EXTENSION)).count();
        assertTrue(parquetBefore > 0);

        TapDropTableEvent dropEvent = new TapDropTableEvent();
        dropEvent.setTableId("to_drop");
        service.dropTable(null, dropEvent);

        assertFalse(catalog.catalog().tableExists(id));
        long parquetAfter =
                Files.exists(dataDir)
                        ? Files.walk(dataDir).filter(p -> p.toString().endsWith(TestFixtures.DATA_FILE_EXTENSION)).count()
                        : 0;
        assertEquals(0, parquetAfter, "dropTable(purge=true) must remove data files");
        assertEquals(1L, stateStore.nextSeq(id), "dropTable must clear table state");
        service.stop();
    }

    @Test
    void createIndexIsIgnoredAndFieldDdlTriggersStickyFailure(@TempDir Path tempDir)
            throws Exception {
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        IcebergConfig config = TestFixtures.newTestConfig(tempDir, "db", 10, 60_000);

        TapTable tapTable = TestFixtures.simpleTapTable("ddl_tbl");
        TableIdentifier id = TableIdentifier.of("db", "ddl_tbl");
        createTable(catalog, config, tapTable, 2, Collections.emptyList());

        // TapCreateIndexEvent is a no-op
        CommitStateStore store0 = new CommitStateStore(new TestFixtures.MemoryKVMap());
        IcebergService idxSvc =
                new IcebergService(
                        config,
                        catalog,
                        store0,
                        new TableCommitter(new CommitPlanner(store0.commitUser()), store0.commitUser()),
                        new MicroBatchCoordinator(10, 60_000),
                        null,
                        null);
        idxSvc.createIndex(null, tapTable, new TapCreateIndexEvent());
        // Still accepts writes afterwards
        idxSvc.writeRecords(
                null,
                List.of(TestFixtures.initialInsert("ddl_tbl", Map.of("id", 1L, "name", "ok"))),
                tapTable);
        idxSvc.afterInitialSync(null, tapTable);
        idxSvc.stop();

        // Each unsupported field-level DDL triggers ICEBERG_DDL_UNSUPPORTED and makes service sticky-failed
        List<io.tapdata.entity.event.ddl.TapDDLEvent> unsupportedDdls =
                List.of(
                        new TapNewFieldEvent(),
                        new TapDropFieldEvent(),
                        new TapAlterFieldNameEvent(),
                        new TapAlterFieldAttributesEvent());
        for (io.tapdata.entity.event.ddl.TapDDLEvent ddl : unsupportedDdls) {
            ddl.setTableId("ddl_tbl");
            CommitStateStore st = new CommitStateStore(new TestFixtures.MemoryKVMap());
            IcebergService svc =
                    new IcebergService(
                            config,
                            catalog,
                            st,
                            new TableCommitter(new CommitPlanner(st.commitUser()), st.commitUser()),
                            new MicroBatchCoordinator(10, 60_000),
                            null,
                            null);
            IcebergConnectorException ex =
                    assertThrows(
                            IcebergConnectorException.class,
                            () -> svc.handleUnsupportedDdl(null, ddl));
            assertEquals(IcebergErrorCode.ICEBERG_DDL_UNSUPPORTED, ex.getErrorCode());

            // Subsequent write must be rejected by sticky failure without writing any data
            IcebergConnectorException subsequent =
                    assertThrows(
                            IcebergConnectorException.class,
                            () ->
                                    svc.writeRecords(
                                            null,
                                            List.of(
                                                    TestFixtures.initialInsert(
                                                            "ddl_tbl", Map.of("id", 99L, "name", "blocked"))),
                                            tapTable));
            assertEquals(IcebergErrorCode.ICEBERG_DDL_UNSUPPORTED, subsequent.getErrorCode());
        }

        // Only the 1 row written before DDL exists
        Table reloaded = catalog.catalog().loadTable(id);
        reloaded.refresh();
        assertEquals(1, TestFixtures.readAllRows(reloaded).size());
    }

    private static Table createTable(
            CatalogHandle catalog,
            IcebergConfig config,
            TapTable tapTable,
            int formatVersion,
            List<io.tapdata.connector.iceberg.config.TableSettings.PartitionFieldSpec> partitionSpec) {
        io.tapdata.connector.iceberg.config.TableSettings settings =
                new io.tapdata.connector.iceberg.config.TableSettings(
                        Collections.emptyList(),
                        partitionSpec,
                        null,
                        formatVersion,
                        Collections.emptyMap());
        Schema schema =
                io.tapdata.connector.iceberg.schema.TapSchemaMapper.toIcebergSchema(
                        tapTable, settings, config.getWriteOptions(), formatVersion);
        org.apache.iceberg.PartitionSpec spec =
                io.tapdata.connector.iceberg.schema.TapSchemaMapper.toPartitionSpec(
                        schema, settings, formatVersion);
        return TestFixtures.createTableWithVersion(
                catalog, "db", tapTable.getName(), schema, spec, formatVersion, Collections.emptyMap());
    }
}
