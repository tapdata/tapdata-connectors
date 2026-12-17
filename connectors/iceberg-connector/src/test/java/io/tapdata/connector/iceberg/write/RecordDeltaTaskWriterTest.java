package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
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
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecordDeltaTaskWriterTest {

    @Test
    void deduplicatesSameKeyWithinSingleCommitAndRoutesPkOnlyDeleteOnDatePartition(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newInMemoryCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.required(2, "dt", Types.DateType.get()),
                                    Types.NestedField.optional(3, "name", Types.StringType.get())),
                            Set.of(1, 2));
            PartitionSpec spec = PartitionSpec.builderFor(schema).day("dt").build();
            Table table =
                    TestFixtures.createTableWithVersion(handle, "db", "events", schema, spec, 2, Map.of());
            TableHandle tableHandle = new TableHandle(TableIdentifier.of("db", "events"), table);

            // Commit 1: write same PK twice within ONE commit -> BaseEqualityDeltaWriter emits pos-delete
            RecordDeltaTaskWriter w1 =
                    RecordDeltaTaskWriter.create(
                            tableHandle, "job-1", 1L, Set.of(1, 2), IcebergWriteOptions.defaults());
            Schema delSchema = w1.deleteSchema();
            LocalDate d1 = LocalDate.of(2026, 12, 13);

            GenericRecord k1 = GenericRecord.create(delSchema);
            k1.setField("id", 10L);
            k1.setField("dt", d1);
            GenericRecord r1a = GenericRecord.create(schema);
            r1a.setField("id", 10L);
            r1a.setField("dt", d1);
            r1a.setField("name", "first");
            w1.upsert(k1, r1a);

            GenericRecord r1b = GenericRecord.create(schema);
            r1b.setField("id", 10L);
            r1b.setField("dt", d1);
            r1b.setField("name", "second");
            w1.upsert(k1, r1b);

            WriteResult res1 = w1.complete();
            assertTrue(res1.dataFiles().length > 0);
            assertTrue(res1.deleteFiles().length > 0);
            commitRowDelta(table, res1);

            List<Record> after1 = TestFixtures.readAllRows(table);
            assertEquals(1, after1.size());
            assertEquals("second", after1.get(0).getField("name"));

            // Commit 2: PK-only DELETE on date-partitioned table (no non-PK columns)
            RecordDeltaTaskWriter w2 =
                    RecordDeltaTaskWriter.create(
                            tableHandle, "job-1", 2L, Set.of(1, 2), IcebergWriteOptions.defaults());
            w2.deleteKey(k1);
            WriteResult res2 = w2.complete();
            assertEquals(0, res2.dataFiles().length);
            assertEquals(1, res2.deleteFiles().length);
            commitRowDelta(table, res2);

            assertEquals(0, TestFixtures.readAllRows(table).size());
        }
    }

    private static void commitRowDelta(Table table, WriteResult res) {
        RowDelta rd = table.newRowDelta();
        for (DataFile df : res.dataFiles()) {
            rd.addRows(df);
        }
        for (DeleteFile df : res.deleteFiles()) {
            rd.addDeletes(df);
        }
        rd.commit();
    }
}
