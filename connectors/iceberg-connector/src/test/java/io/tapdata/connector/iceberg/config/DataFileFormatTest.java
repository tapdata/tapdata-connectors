package io.tapdata.connector.iceberg.config;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Spec §23.2: which file format a table is written with. */
class DataFileFormatTest {

    @TempDir Path tempDir;

    private CatalogHandle catalog;

    @BeforeEach
    void setUp() {
        catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
    }

    @Test
    void parseConfiguredTreatsBlankAsNotConfiguredAndRejectsOtherFormats() {
        assertNull(DataFileFormat.parseConfigured(null));
        assertNull(DataFileFormat.parseConfigured("  "));
        assertEquals(DataFileFormat.PARQUET, DataFileFormat.parseConfigured(" Parquet "));
        assertEquals(DataFileFormat.ORC, DataFileFormat.parseConfigured("ORC"));

        IcebergConnectorException e =
                assertThrows(
                        IcebergConnectorException.class, () -> DataFileFormat.parseConfigured("avro"));
        assertEquals(IcebergErrorCode.ICEBERG_CONFIG_INVALID, e.getErrorCode());
        assertTrue(e.getMessage().contains("parquet or orc"), e.getMessage());
    }

    @Test
    void existingTableWithoutPropertyIsWrittenAsParquet() {
        assertEquals(DataFileFormat.PARQUET, DataFileFormat.resolveExisting(table(null, null), null));
    }

    @Test
    void existingTableIsFollowedWhenNothingIsConfigured() {
        assertEquals(DataFileFormat.ORC, DataFileFormat.resolveExisting(table(null, "orc"), null));
        assertEquals(
                DataFileFormat.PARQUET, DataFileFormat.resolveExisting(table(null, "parquet"), null));
    }

    @Test
    void configuredFormatWinsOverTheTableEvenWhenTheTableIsUnsupported() {
        Table orc = table(null, "orc");
        assertEquals(
                DataFileFormat.PARQUET, DataFileFormat.resolveExisting(orc, DataFileFormat.PARQUET));
        Table avro = table(null, "avro");
        assertEquals(DataFileFormat.ORC, DataFileFormat.resolveExisting(avro, DataFileFormat.ORC));
    }

    @Test
    void existingTableWithUnsupportedFormatFailsWhenNothingIsConfigured() {
        IcebergConnectorException e =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> DataFileFormat.resolveExisting(table(null, "avro"), null));
        assertEquals(IcebergErrorCode.ICEBERG_CONFIG_INVALID, e.getErrorCode());
        assertTrue(e.getMessage().contains("fileFormat"), e.getMessage());
        assertTrue(e.getMessage().contains("avro"), e.getMessage());
    }

    @Test
    void createdTableDefaultsToParquetAndFollowsTableProperties() {
        assertEquals(
                DataFileFormat.PARQUET,
                DataFileFormat.resolveForCreate(null, Collections.emptyMap()));
        assertEquals(
                DataFileFormat.PARQUET,
                DataFileFormat.resolveForCreate(null, Map.of("other", "1")));
        assertEquals(
                DataFileFormat.ORC,
                DataFileFormat.resolveForCreate(
                        null, Map.of(TableProperties.DEFAULT_FILE_FORMAT, " ORC ")));
    }

    @Test
    void createdTableRejectsUnsupportedTablePropertiesUnlessAFormatIsConfigured() {
        Map<String, String> avro = Map.of(TableProperties.DEFAULT_FILE_FORMAT, "avro");
        assertThrows(
                IcebergConnectorException.class, () -> DataFileFormat.resolveForCreate(null, avro));
        assertEquals(
                DataFileFormat.PARQUET,
                DataFileFormat.resolveForCreate(DataFileFormat.PARQUET, avro));
    }

    @Test
    void overriddenPropertyFormatReportsOnlyARealDisagreement() {
        Map<String, String> orc = Map.of(TableProperties.DEFAULT_FILE_FORMAT, "orc");
        assertEquals(
                "orc",
                DataFileFormat.overriddenPropertyFormat(DataFileFormat.PARQUET, orc));
        assertNull(DataFileFormat.overriddenPropertyFormat(DataFileFormat.ORC, orc));
        assertNull(DataFileFormat.overriddenPropertyFormat(null, orc));
        assertNull(
                DataFileFormat.overriddenPropertyFormat(
                        DataFileFormat.PARQUET, Collections.emptyMap()));
    }

    @Test
    void mapsToIcebergFormatCompressionPropertyAndPropertyValue() {
        assertEquals(FileFormat.PARQUET, DataFileFormat.PARQUET.toIceberg());
        assertEquals(FileFormat.ORC, DataFileFormat.ORC.toIceberg());
        assertEquals(
                TableProperties.PARQUET_COMPRESSION, DataFileFormat.PARQUET.compressionProperty());
        assertEquals(TableProperties.ORC_COMPRESSION, DataFileFormat.ORC.compressionProperty());
        assertEquals("parquet", DataFileFormat.PARQUET.tablePropertyValue());
        assertEquals("orc", DataFileFormat.ORC.tablePropertyValue());
    }

    @Test
    void handleFollowsTheTableAndKeepsItsFormatAcrossRefreshes() {
        Table table = table("keep", "orc");
        TableHandle handle = new TableHandle(TableIdentifier.of("db", "keep"), table);
        assertEquals(DataFileFormat.ORC, handle.format());

        table.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT, "parquet").commit();
        handle.refresh();
        assertEquals("parquet", table.properties().get(TableProperties.DEFAULT_FILE_FORMAT));
        assertEquals(DataFileFormat.ORC, handle.format(), "a running task must keep its format");
    }

    /** Table with the given {@code write.format.default}; null removes the property entirely. */
    private Table table(String name, String defaultFormat) {
        Table table =
                TestFixtures.createTableWithVersion(
                        catalog,
                        "db",
                        name == null ? "fmt_" + System.nanoTime() : name,
                        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                        PartitionSpec.unpartitioned(),
                        2,
                        Collections.emptyMap());
        if (defaultFormat == null) {
            table.updateProperties().remove(TableProperties.DEFAULT_FILE_FORMAT).commit();
        } else {
            table.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT, defaultFormat).commit();
        }
        return table;
    }
}
