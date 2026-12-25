package io.tapdata.connector.iceberg.table;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.V2WriteAssertions;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.connector.iceberg.config.DataFileFormat;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Spec §23.2 as applied by the resolver: created tables record their format, existing tables are
 * followed, overridden with a warning, or rejected.
 */
class TableResolverFileFormatTest {

    private static final String FORMAT = TableProperties.DEFAULT_FILE_FORMAT;
    private static final String DELETE_FORMAT = TableProperties.DELETE_DEFAULT_FILE_FORMAT;

    @TempDir Path tempDir;

    private CatalogHandle catalog;
    private IcebergConfig config;
    private TableResolver resolver;
    private final List<String> logs = new ArrayList<>();
    private final Log log =
            (Log)
                    Proxy.newProxyInstance(
                            Log.class.getClassLoader(),
                            new Class<?>[] {Log.class},
                            (proxy, method, args) -> {
                                logs.add(method.getName() + " " + fill(args[0].toString(), args));
                                return null;
                            });

    @BeforeEach
    void setUp() {
        catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        use(Map.of());
    }

    @AfterEach
    void close() throws Exception {
        catalog.close();
    }

    @ParameterizedTest
    @CsvSource({"parquet,parquet", "avro,parquet", "'',''", "' parquet ','  '", "custom,custom",
            "orc,parquet", "parquet,custom"})
    void writesPhysicalOrcDespiteTableDefaults(String dataFormat, String deleteFormat) throws Exception {
        use(Map.of("fileFormat", "orc"));
        TapTable tapTable = TestFixtures.simpleTapTable("mixed");
        Table table = existingOrders(tapTable, Map.of(FORMAT, dataFormat, DELETE_FORMAT, deleteFormat));
        IcebergService service = service();
        try {
            V2WriteAssertions.assertInitialAndCdc(service, tapTable, table, "orc");
            assertEquals(dataFormat, table.properties().get(FORMAT));
            assertEquals(deleteFormat, table.properties().get(DELETE_FORMAT));
            String declared = dataFormat.isBlank() ? "parquet" : dataFormat.trim();
            assertEquals(declared.equals("orc") ? 0 : 1,
                    count("iceberg_file_format_mismatch table=db.mixed configuredFormat=orc tableFormat=" + declared));
            assertEquals(deleteFormat.isBlank() ? 0 : 1, count("iceberg_delete_format_ignored"));
        } finally {
            service.stop();
        }
    }

    @Test
    void keepsFormatAcrossOpenAndReopenedWriters() throws Exception {
        TapTable tapTable = TestFixtures.simpleTapTable("orders");
        Table table = existingOrders(tapTable, Map.of(FORMAT, "orc"));
        IcebergService service = service();
        try {
            for (int i = 1; i <= 4; i++) {
                if (i == 2 || i == 3) {
                    table.updateProperties().set(FORMAT, i == 2 ? "parquet" : "avro").commit();
                }
                service.writeRecords(null, List.of(TestFixtures.initialInsert(
                        "orders", Map.of("id", (long) i, "name", "n" + i))), tapTable);
            }
            table.refresh();
            int files = 0;
            for (var snapshot : table.snapshots()) {
                for (DataFile file : snapshot.addedDataFiles(table.io())) {
                    assertEquals(FileFormat.ORC, file.format());
                    assertTrue(file.location().endsWith(".orc"));
                    files++;
                }
            }
            assertEquals(2, files);
            assertEquals(4, TestFixtures.readAllRows(table).size());
            assertEquals(2, count("fileFormat=orc"), logs.toString());
            assertEquals(0, count("fileFormat=parquet"));
        } finally {
            service.stop();
        }
    }

    @Test
    void dropClearsPinnedFormatAndCreateWarnsOnUnsupportedOverrides() {
        TableIdentifier id = idOf(existingTable("t", Map.of(FORMAT, "orc")));
        assertEquals(DataFileFormat.ORC, resolver.load(id).format());
        resolver.drop(id, true);
        existingTable("t", Map.of(FORMAT, "parquet"));
        assertEquals(DataFileFormat.PARQUET, resolver.load(id).format());

        use(Map.of("fileFormat", "orc", "tableProperties", Map.of(FORMAT, " AVRO ", DELETE_FORMAT, "parquet")));
        resolver.load(create("new_orders").id());
        assertEquals(1, count("iceberg_file_format_overridden table=db.new_orders propertyFormat=avro"));
        assertEquals(1, count("iceberg_delete_format_ignored table=db.new_orders"));
    }

    private Table existingOrders(TapTable tapTable, Map<String, String> props) {
        Schema schema = TapSchemaMapper.toIcebergSchema(
                tapTable, settings(tapTable.getName()), config.getWriteOptions(), 2);
        return TestFixtures.createTableWithVersion(
                catalog, "db", tapTable.getName(), schema, PartitionSpec.unpartitioned(), 2, props);
    }

    private IcebergService service() {
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String user = store.commitUser();
        return new IcebergService(config, catalog, store, new TableCommitter(new CommitPlanner(user), user),
                new MicroBatchCoordinator(2, 60_000L), offset -> {}, log);
    }

    @Test
    void createdTableRecordsTheConfiguredFormat() {
        use(Map.of("fileFormat", "orc"));

        TableHandle handle = create("cfg_orc");

        assertEquals(DataFileFormat.ORC, handle.format());
        assertEquals("orc", handle.table().properties().get(FORMAT));
    }

    @Test
    void createdTableFollowsTablePropertiesAndDefaultsToParquet() {
        use(Map.of("tableProperties", Map.of(FORMAT, "orc")));
        assertEquals("orc", create("props_orc").table().properties().get(FORMAT));

        use(Map.of());
        assertEquals("parquet", create("plain").table().properties().get(FORMAT));
    }

    @Test
    void createdTableRejectsUnsupportedTableProperties() {
        use(Map.of("tableProperties", Map.of(FORMAT, "avro")));

        IcebergConnectorException e = assertThrows(IcebergConnectorException.class, this::createBad);
        assertEquals(IcebergErrorCode.ICEBERG_CONFIG_INVALID, e.getErrorCode());
        assertTrue(e.getMessage().contains("parquet or orc"), e.getMessage());
    }

    @Test
    void configuredFormatOverridesTablePropertiesAndSaysSo() {
        use(Map.of("fileFormat", "orc", "tableProperties", Map.of(FORMAT, "parquet")));

        TableHandle handle = create("both");

        assertEquals(DataFileFormat.ORC, handle.format());
        assertEquals("orc", handle.table().properties().get(FORMAT));
        assertEquals(1, count("iceberg_file_format_overridden table=db.both"));
    }

    @Test
    void loadWarnsOnceWhenTheConfiguredFormatDiffersAndLeavesTheTableAlone() {
        Table existing = existingTable("mixed", Map.of(FORMAT, "orc"));
        use(Map.of("fileFormat", "parquet"));

        TableHandle first = resolver.load(idOf(existing));
        TableHandle second = resolver.load(idOf(existing));

        assertEquals(DataFileFormat.PARQUET, first.format());
        assertEquals(DataFileFormat.PARQUET, second.format());
        existing.refresh();
        assertEquals("orc", existing.properties().get(FORMAT));
        assertEquals(
                1,
                count(
                        "iceberg_file_format_mismatch table=db.mixed configuredFormat=parquet tableFormat=orc"),
                logs.toString());
    }

    @Test
    void loadWarnsWhenTheTableSetsADifferentDeleteFormat() {
        Table existing = existingTable("delfmt", Map.of(FORMAT, "orc", DELETE_FORMAT, "parquet"));
        use(Map.of());

        assertEquals(DataFileFormat.ORC, resolver.load(idOf(existing)).format());
        assertEquals(
                1,
                count(
                        "iceberg_delete_format_ignored table=db.delfmt deleteFormat=parquet fileFormat=orc"),
                logs.toString());
        assertFalse(logs.toString().contains("iceberg_file_format_mismatch"), logs.toString());
    }

    @Test
    void loadIsSilentWhenTheFormatsAgree() {
        Table existing = existingTable("quiet", Map.of(FORMAT, "orc"));
        use(Map.of("fileFormat", " ORC "));

        assertEquals(DataFileFormat.ORC, resolver.load(idOf(existing)).format());
        assertTrue(logs.isEmpty(), logs.toString());
    }

    @Test
    void loadRejectsAnUnsupportedTableFormatOnlyWhenNothingIsConfigured() {
        Table existing = existingTable("avro_tbl", Map.of(FORMAT, "avro"));
        use(Map.of());

        IcebergConnectorException e =
                assertThrows(
                        IcebergConnectorException.class, () -> resolver.load(idOf(existing)));
        assertEquals(IcebergErrorCode.ICEBERG_CONFIG_INVALID, e.getErrorCode());
        assertTrue(e.getMessage().contains("db.avro_tbl"), e.getMessage());

        use(Map.of("fileFormat", "orc"));
        assertEquals(DataFileFormat.ORC, resolver.load(idOf(existing)).format());
    }

    private void use(Map<String, Object> nodeExtra) {
        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", tempDir.toUri().toString());
        conn.put("namespace", "db");
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("microBatchMaxRecords", 10);
        node.put("commitIntervalMs", 1000);
        node.put("commitTimeoutMs", 30000);
        node.put("stopTimeoutSeconds", 30);
        node.putAll(nodeExtra);
        config = IcebergConfig.fromMaps(conn, node, Collections.emptyMap());
        resolver = new TableResolver(catalog, config, log);
    }

    private TableHandle create(String name) {
        return resolver.create(TableIdentifier.of("db", name), TestFixtures.simpleTapTable(name), settings(name));
    }

    private TableHandle createBad() {
        return create("bad");
    }

    private TableSettings settings(String name) {
        return config.tableSettingsFor(name);
    }

    private static TableIdentifier idOf(Table existing) {
        // HadoopCatalog reports full names; the identifier is rebuilt from the short name.
        String fullName = existing.name();
        return TableIdentifier.of("db", fullName.substring(fullName.lastIndexOf('.') + 1));
    }

    private Table existingTable(String name, Map<String, String> props) {
        return TestFixtures.createTableWithVersion(
                catalog,
                "db",
                name,
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                PartitionSpec.unpartitioned(),
                2,
                props);
    }

    /** Renders an SLF4J-style template: a varargs array arrives as the single second argument. */
    private static String fill(String template, Object[] args) {
        Object[] values =
                args.length == 2 && args[1] instanceof Object[]
                        ? (Object[]) args[1]
                        : Arrays.copyOfRange(args, 1, args.length);
        StringBuilder out = new StringBuilder();
        int at = 0;
        for (Object value : values) {
            int placeholder = template.indexOf("{}", at);
            if (placeholder < 0) {
                break;
            }
            out.append(template, at, placeholder).append(value);
            at = placeholder + 2;
        }
        return out.append(template.substring(at)).toString();
    }

    private int count(String fragment) {
        String text = logs.toString();
        int result = 0;
        for (int at = text.indexOf(fragment); at >= 0; at = text.indexOf(fragment, at + 1)) {
            result++;
        }
        return result;
    }
}
