package io.tapdata.connector.iceberg.schema;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.write.RecordAppendTaskWriter;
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

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Edge values that differ most between file formats: timestamps around the 1582 calendar switch
 * (ORC keeps a calendar in its timestamp columns), microsecond precision, and the widest decimal.
 * Runs once per fixture file format, Parquet and ORC.
 */
class FileTypeEdgeValueRoundTripTest {

    private static final List<LocalDateTime> LOCAL_TIMESTAMPS =
            List.of(
                    LocalDateTime.of(1000, 1, 1, 0, 0, 0),
                    LocalDateTime.of(1500, 6, 15, 12, 30, 45, 123_456_000),
                    LocalDateTime.of(1582, 10, 4, 23, 59, 59, 999_999_000),
                    LocalDateTime.of(1582, 10, 15, 0, 0, 0),
                    LocalDateTime.of(1582, 10, 15, 0, 0, 0, 1_000),
                    LocalDateTime.of(2026, 12, 19, 1, 2, 3, 123_456_000),
                    LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999_999_000));

    @TempDir Path tempDir;

    @Test
    void roundTripsTimestampsAroundTheCalendarSwitchMicrosAndWidestDecimal()
            throws Exception {
        Schema schema =
                new Schema(
                        Types.NestedField.required(1, "id", Types.LongType.get()),
                        Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()),
                        Types.NestedField.optional(3, "tstz", Types.TimestampType.withZone()),
                        Types.NestedField.optional(4, "date", Types.DateType.get()),
                        Types.NestedField.optional(5, "time", Types.TimeType.get()),
                        Types.NestedField.optional(
                                6, "dec", Types.DecimalType.of(38, 10)));
        try (CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Table table =
                    TestFixtures.createTableWithVersion(
                            catalog, "db", "edge", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableHandle handle = new TableHandle(TableIdentifier.of("db", "edge"), table);

            List<GenericRecord> written = new ArrayList<>();
            for (int i = 0; i < LOCAL_TIMESTAMPS.size(); i++) {
                LocalDateTime ts = LOCAL_TIMESTAMPS.get(i);
                GenericRecord record = GenericRecord.create(schema);
                record.setField("id", (long) i);
                record.setField("ts", ts);
                record.setField("tstz", ts.atOffset(ZoneOffset.ofHours(8)));
                record.setField("date", LocalDate.of(1582, 10, 4).plusDays(i));
                record.setField("time", LocalTime.of(23, 59, 59, 123_456_000));
                record.setField("dec", new BigDecimal("9999999999999999999999999999.9999999999"));
                written.add(record);
            }

            RecordAppendTaskWriter writer =
                    new RecordAppendTaskWriter(handle, "job", 1L, IcebergWriteOptions.defaults());
            for (GenericRecord record : written) {
                writer.write(record);
            }
            WriteResult result = writer.complete();
            writer.close();
            org.apache.iceberg.AppendFiles append = table.newAppend();
            for (DataFile file : result.dataFiles()) {
                append.appendFile(file);
            }
            append.commit();

            List<Record> read = TestFixtures.readAllRows(table);
            assertEquals(written.size(), read.size());
            for (int i = 0; i < written.size(); i++) {
                GenericRecord expected = written.get(i);
                Record actual = read.get(i);
                assertEquals(expected.getField("id"), actual.getField("id"), "id at row " + i);
                assertEquals(expected.getField("ts"), actual.getField("ts"), "ts at row " + i);
                // Generic readers normalise zoned timestamps to UTC, so compare the instant.
                assertEquals(
                        ((OffsetDateTime) expected.getField("tstz")).toInstant(),
                        ((OffsetDateTime) actual.getField("tstz")).toInstant(),
                        "tstz at row " + i);
                assertEquals(expected.getField("date"), actual.getField("date"), "date at row " + i);
                assertEquals(expected.getField("time"), actual.getField("time"), "time at row " + i);
                assertEquals(0,
                        ((BigDecimal) expected.getField("dec")).compareTo((BigDecimal) actual.getField("dec")),
                        "dec at row " + i);
            }
        }
    }

    @Test
    void connectorConversionKeepsPreGregorianTimestamps() {
        LocalDateTime converted =
                (LocalDateTime)
                        TapTypeMapper.convertValue(
                                "ts",
                                Types.TimestampType.withoutZone(),
                                "1582-10-04 10:20:30");
        assertEquals(LocalDateTime.of(1582, 10, 4, 10, 20, 30), converted);
        OffsetDateTime convertedTz =
                (OffsetDateTime)
                        TapTypeMapper.convertValue(
                                "tstz",
                                Types.TimestampType.withZone(),
                                OffsetDateTime.of(1000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));
        assertEquals(OffsetDateTime.of(1000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC), convertedTz);
    }
}
