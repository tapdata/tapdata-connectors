package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.apache.hadoop.conf.Configuration;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ORC-specific behaviour: every accepted codec is applied to data files, equality delete files and
 * position delete files alike, and the table still reads back correctly.
 */
class OrcCompressionTest {

    private static final int ROWS = 1000;
    private static final long UPSERTED_ID = 5L;

    @TempDir Path tempDir;

    @ParameterizedTest
    @ValueSource(strings = {"zstd", "snappy", "zlib", "lz4", "none"})
    void codecAppliesToDataEqualityDeleteAndPositionDeleteFiles(String codec) throws Exception {
        CompressionKind expected = CompressionKind.valueOf(codec.toUpperCase(Locale.ROOT));
        try (CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Table table = orcTable(catalog, "t");
            TableHandle handle = new TableHandle(TableIdentifier.of("db", "t"), table);
            IcebergWriteOptions options = options(codec);

            RecordAppendTaskWriter appender = new RecordAppendTaskWriter(handle, "job", 1L, options);
            for (long id : ids()) {
                appender.write(row(table.schema(), id, "user-" + id));
            }
            WriteResult appended = appender.complete();
            appender.close();
            assertEquals(1, appended.dataFiles().length);
            assertOrcCompressedAs(expected, appended.dataFiles()[0].location());
            commit(table, appended);

            RecordDeltaTaskWriter upserter =
                    RecordDeltaTaskWriter.create(handle, "job", 2L, Set.of(1), options);
            for (long id : ids()) {
                upserter.deleteKey(key(upserter.deleteSchema(), id));
            }
            // The same key written twice in one commit makes the writer emit a position delete.
            upserter.upsert(key(upserter.deleteSchema(), UPSERTED_ID), row(table.schema(), UPSERTED_ID, "kept"));
            upserter.upsert(key(upserter.deleteSchema(), UPSERTED_ID), row(table.schema(), UPSERTED_ID, "kept"));
            WriteResult deleted = upserter.complete();
            upserter.close();

            assertEquals(1, deleted.dataFiles().length);
            assertOrcCompressedAs(expected, deleted.dataFiles()[0].location());
            assertEquals(2, deleted.deleteFiles().length, "one equality delete, one position delete");
            for (DeleteFile file : deleted.deleteFiles()) {
                assertOrcCompressedAs(expected, file.location());
            }
            commit(table, deleted);

            List<Record> remaining = TestFixtures.readAllRows(table);
            assertEquals(1, remaining.size());
            assertEquals(UPSERTED_ID, remaining.get(0).getField("id"));
            assertEquals("kept", remaining.get(0).getField("name"));
        }
    }

    /** Data and delete files of one write always go into a single commit. */
    private static void commit(Table table, WriteResult result) {
        if (result.deleteFiles().length == 0) {
            AppendFiles append = table.newAppend();
            for (DataFile file : result.dataFiles()) {
                append.appendFile(file);
            }
            append.commit();
            return;
        }
        RowDelta delta = table.newRowDelta();
        for (DataFile file : result.dataFiles()) {
            delta.addRows(file);
        }
        for (DeleteFile file : result.deleteFiles()) {
            delta.addDeletes(file);
        }
        delta.commit();
    }

    private static void assertOrcCompressedAs(CompressionKind expected, String location)
            throws Exception {
        assertTrue(location.endsWith(".orc"), location);
        org.apache.orc.Reader reader =
                OrcFile.createReader(new org.apache.hadoop.fs.Path(location), new OrcFile.ReaderOptions(new Configuration()));
        assertEquals(expected, reader.getCompressionKind(), location);
    }

    private static Table orcTable(CatalogHandle catalog, String name) {
        Schema schema =
                new Schema(
                        Types.NestedField.required(1, "id", Types.LongType.get()),
                        Types.NestedField.optional(2, "name", Types.StringType.get()));
        return TestFixtures.createTableWithVersion(
                catalog,
                "db",
                name,
                schema,
                PartitionSpec.unpartitioned(),
                2,
                Map.of(TableProperties.DEFAULT_FILE_FORMAT, "orc",
                        TableProperties.DELETE_ORC_COMPRESSION, "snappy"));
    }

    private static IcebergWriteOptions options(String orcCodec) {
        Map<String, Object> node = new java.util.LinkedHashMap<>();
        node.put("microBatchMaxRecords", ROWS * 2);
        node.put("orcCompressionCodec", orcCodec);
        return IcebergConfig.fromMaps(
                        Map.of("catalogType", "hadoop", "warehouse", "file:///tmp/wh", "namespace", "db"),
                        node,
                        Collections.emptyMap())
                .getWriteOptions();
    }

    private static long[] ids() {
        long[] ids = new long[ROWS];
        Random random = new Random(20261219L);
        for (int i = 0; i < ROWS; i++) {
            ids[i] = 100L + random.nextInt(1_000_000);
        }
        return ids;
    }

    private static GenericRecord row(Schema schema, long id, String name) {
        GenericRecord record = GenericRecord.create(schema);
        record.setField("id", id);
        record.setField("name", name);
        return record;
    }

    private static GenericRecord key(Schema deleteSchema, long id) {
        GenericRecord key = GenericRecord.create(deleteSchema);
        key.setField("id", id);
        return key;
    }
}
