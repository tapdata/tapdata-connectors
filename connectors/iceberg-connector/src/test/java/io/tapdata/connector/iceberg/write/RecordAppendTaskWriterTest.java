package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecordAppendTaskWriterTest {

    @Test
    void writesUnpartitionedAndDateTimestampPartitionedTablesAndSupportsAbort(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            // 1. Unpartitioned table
            Schema unpartSchema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            Table t1 =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "unpart", unpartSchema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableHandle h1 = new TableHandle(TableIdentifier.of("db", "unpart"), t1);

            RecordAppendTaskWriter w1 =
                    new RecordAppendTaskWriter(h1, "job-1", 1L, IcebergWriteOptions.defaults());
            for (long i = 1; i <= 5; i++) {
                GenericRecord r = GenericRecord.create(unpartSchema);
                r.setField("id", i);
                r.setField("name", "v" + i);
                w1.write(r);
            }
            WriteResult res1 = w1.complete();
            assertTrue(res1.dataFiles().length > 0);
            assertEquals(0, res1.deleteFiles().length);

            AppendFiles append1 = t1.newAppend();
            for (DataFile df : res1.dataFiles()) {
                append1.appendFile(df);
            }
            append1.commit();
            assertEquals(5, TestFixtures.readAllRows(t1).size());

            // 2. Partitioned by DATE and TIMESTAMP (verifies InternalRecordWrapper works without ClassCastException)
            Schema partSchema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.required(2, "dt", Types.DateType.get()),
                                    Types.NestedField.required(3, "ts", Types.TimestampType.withoutZone())),
                            Set.of(1, 2, 3));
            PartitionSpec partSpec = PartitionSpec.builderFor(partSchema).day("dt").hour("ts").build();
            Table t2 =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "part_dt", partSchema, partSpec, 2, Map.of());
            TableHandle h2 = new TableHandle(TableIdentifier.of("db", "part_dt"), t2);

            RecordAppendTaskWriter w2 =
                    new RecordAppendTaskWriter(h2, "job-1", 1L, IcebergWriteOptions.defaults());
            GenericRecord p1 = GenericRecord.create(partSchema);
            p1.setField("id", 1L);
            p1.setField("dt", LocalDate.of(2026, 12, 12));
            p1.setField("ts", LocalDateTime.of(2026, 12, 12, 10, 0, 0));
            w2.write(p1);

            GenericRecord p2 = GenericRecord.create(partSchema);
            p2.setField("id", 2L);
            p2.setField("dt", LocalDate.of(2026, 12, 13));
            p2.setField("ts", LocalDateTime.of(2026, 12, 13, 14, 30, 0));
            w2.write(p2);

            WriteResult res2 = w2.complete();
            assertEquals(2, res2.dataFiles().length);
            AppendFiles append2 = t2.newAppend();
            for (DataFile df : res2.dataFiles()) {
                append2.appendFile(df);
            }
            append2.commit();
            List<Record> rows2 = TestFixtures.readAllRows(t2);
            assertEquals(2, rows2.size());

            // 3. abort() deletes written files and leaves zero orphan files on disk
            Path dataDir = Path.of(java.net.URI.create(t1.location())).resolve("data");
            long parquetBeforeAbort;
            try (var stream = java.nio.file.Files.walk(dataDir)) {
                parquetBeforeAbort = stream.filter(p -> p.toString().endsWith(TestFixtures.DATA_FILE_EXTENSION)).count();
            }

            RecordAppendTaskWriter w3 =
                    new RecordAppendTaskWriter(h1, "job-1", 2L, IcebergWriteOptions.defaults());
            GenericRecord r3 = GenericRecord.create(unpartSchema);
            r3.setField("id", 99L);
            r3.setField("name", "aborted");
            w3.write(r3);
            w3.abort();
            assertEquals(5, TestFixtures.readAllRows(t1).size());
            long parquetAfterAbort;
            try (var stream = java.nio.file.Files.walk(dataDir)) {
                parquetAfterAbort = stream.filter(p -> p.toString().endsWith(TestFixtures.DATA_FILE_EXTENSION)).count();
            }
            assertEquals(parquetBeforeAbort, parquetAfterAbort, "abort() must delete aborted Parquet files");

            // 4. Two writers reusing the same commitSeq emit distinct UUID paths (no silent overwrite)
            RecordAppendTaskWriter retryA =
                    new RecordAppendTaskWriter(h1, "job-1", 5L, IcebergWriteOptions.defaults());
            retryA.write(r3);
            WriteResult resA = retryA.complete();
            RecordAppendTaskWriter retryB =
                    new RecordAppendTaskWriter(h1, "job-1", 5L, IcebergWriteOptions.defaults());
            retryB.write(r3);
            WriteResult resB = retryB.complete();
            assertFalse(
                    resA.dataFiles()[0].location().equals(resB.dataFiles()[0].location()),
                    "Distinct writer attempts with same commitSeq must not share file path");
        }
    }
}
