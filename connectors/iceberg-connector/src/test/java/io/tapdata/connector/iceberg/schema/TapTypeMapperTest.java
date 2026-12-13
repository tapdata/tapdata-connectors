package io.tapdata.connector.iceberg.schema;

import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapBoolean;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapTime;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TapTypeMapperTest {

    @Test
    void mapsAllPrimitiveAndComplexTypes() {
        AtomicInteger ids = new AtomicInteger(1);
        assertEquals(Types.BooleanType.get(), TapTypeMapper.toIcebergType(new TapBoolean(), "BOOLEAN", ids));
        assertEquals(Types.IntegerType.get(), TapTypeMapper.toIcebergType(new TapNumber().bit(32), "INT", ids));
        assertEquals(Types.LongType.get(), TapTypeMapper.toIcebergType(new TapNumber().bit(64), "BIGINT", ids));
        assertEquals(
                Types.DecimalType.of(20, 0),
                TapTypeMapper.toIcebergType(new TapNumber().bit(64).unsigned(true), "BIGINT UNSIGNED", ids));
        assertEquals(Types.FloatType.get(), TapTypeMapper.toIcebergType(new TapNumber(), "FLOAT", ids));
        assertEquals(Types.DoubleType.get(), TapTypeMapper.toIcebergType(new TapNumber(), "DOUBLE", ids));
        assertEquals(
                Types.DecimalType.of(12, 4),
                TapTypeMapper.toIcebergType(new TapNumber().precision(12).scale(4).fixed(true), "DECIMAL(12,4)", ids));
        assertEquals(Types.StringType.get(), TapTypeMapper.toIcebergType(new TapString(), "VARCHAR(255)", ids));
        assertEquals(Types.BinaryType.get(), TapTypeMapper.toIcebergType(new TapBinary(), "BLOB", ids));
        assertEquals(Types.DateType.get(), TapTypeMapper.toIcebergType(new TapDate(), "DATE", ids));
        assertEquals(Types.TimeType.get(), TapTypeMapper.toIcebergType(new TapTime(), "TIME", ids));
        assertEquals(
                Types.TimestampType.withoutZone(),
                TapTypeMapper.toIcebergType(new TapDateTime().withTimeZone(false), "DATETIME", ids));
        assertEquals(
                Types.TimestampType.withZone(),
                TapTypeMapper.toIcebergType(new TapDateTime().withTimeZone(true), "TIMESTAMPTZ", ids));
        assertTrue(TapTypeMapper.toIcebergType(new TapArray(), "ARRAY", ids).isListType());
        assertTrue(TapTypeMapper.toIcebergType(new TapMap(), "MAP", ids).isMapType());
    }

    @Test
    void rejectsDecimalPrecisionOver38() {
        IcebergConnectorException ex =
                assertThrows(
                        IcebergConnectorException.class,
                        () ->
                                TapTypeMapper.toIcebergType(
                                        new TapNumber().precision(39).scale(2).fixed(true),
                                        "DECIMAL(39,2)",
                                        new AtomicInteger(1)));
        assertEquals(IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE, ex.getErrorCode());
    }

    @Test
    void rejectsIntegerOverflowAndOutOfRangeTime() {
        IcebergConnectorException intOverflow =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> TapTypeMapper.convertValue("c_int", Types.IntegerType.get(), Long.MAX_VALUE));
        assertEquals(IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE, intOverflow.getErrorCode());

        IcebergConnectorException negTime =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> TapTypeMapper.convertValue("c_time", Types.TimeType.get(), "-01:00:00"));
        assertEquals(IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE, negTime.getErrorCode());

        IcebergConnectorException overDayTime =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> TapTypeMapper.convertValue("c_time", Types.TimeType.get(), "25:00:00"));
        assertEquals(IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE, overDayTime.getErrorCode());
    }

    @Test
    void handlesNanZeroDateMicrosTruncationAndExistingV3Nanos() {
        assertNull(TapTypeMapper.convertValue("f", Types.FloatType.get(), Float.NaN));
        assertNull(TapTypeMapper.convertValue("d", Types.DoubleType.get(), Double.NaN));
        assertNull(TapTypeMapper.convertValue("dt", Types.DateType.get(), "0000-00-00"));

        LocalDateTime withNanos = LocalDateTime.of(2026, 12, 13, 10, 20, 30, 123_456_789);
        LocalDateTime microTs =
                (LocalDateTime) TapTypeMapper.convertValue("ts", Types.TimestampType.withoutZone(), withNanos);
        assertEquals(123_456_000, microTs.getNano());

        LocalDateTime nanoTs =
                (LocalDateTime) TapTypeMapper.convertValue("ts_ns", Types.TimestampNanoType.withoutZone(), withNanos);
        assertEquals(123_456_789, nanoTs.getNano());

        OffsetDateTime odtWithNanos = OffsetDateTime.of(withNanos, ZoneOffset.UTC);
        OffsetDateTime nanoTstz =
                (OffsetDateTime) TapTypeMapper.convertValue("tstz_ns", Types.TimestampNanoType.withZone(), odtWithNanos);
        assertEquals(123_456_789, nanoTstz.getNano());

        assertEquals(
                LocalDate.of(2026, 12, 13),
                TapTypeMapper.convertValue("d", Types.DateType.get(), "2026-12-13"));
        assertEquals(
                LocalTime.of(12, 34, 56),
                TapTypeMapper.convertValue("t", Types.TimeType.get(), "12:34:56"));
        assertEquals(
                ByteBuffer.wrap(new byte[] {1, 2}),
                TapTypeMapper.convertValue("b", Types.BinaryType.get(), new byte[] {1, 2}));
        assertEquals(
                new BigDecimal("12.34"),
                TapTypeMapper.convertValue("dec", Types.DecimalType.of(10, 2), "12.34"));
    }

    @Test
    void schemaMapperMarksPrimaryKeyRequiredAndRejectsInvalidPkTypes() {
        TapTable table = new TapTable("orders", "orders");
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        TapField id = new TapField("id", "BIGINT").isPrimaryKey(true);
        id.setTapType(new TapNumber().bit(64));
        TapField name = new TapField("name", "VARCHAR");
        name.setTapType(new TapString());
        fields.put("id", id);
        fields.put("name", name);
        table.setNameFieldMap(fields);

        Schema schema =
                TapSchemaMapper.toIcebergSchema(
                        table, TableSettings.defaults(IcebergWriteOptions.defaults()), IcebergWriteOptions.defaults(), 2);
        assertTrue(schema.findField("id").isRequired());
        assertTrue(schema.findField("name").isOptional());
        assertEquals(java.util.Set.of("id"), schema.identifierFieldNames());

        TapTable badPkTable = new TapTable("bad", "bad");
        LinkedHashMap<String, TapField> badFields = new LinkedHashMap<>();
        TapField fpPk = new TapField("score", "DOUBLE").isPrimaryKey(true);
        fpPk.setTapType(new TapNumber());
        badFields.put("score", fpPk);
        badPkTable.setNameFieldMap(badFields);

        IcebergConnectorException ex =
                assertThrows(
                        IcebergConnectorException.class,
                        () ->
                                TapSchemaMapper.toIcebergSchema(
                                        badPkTable,
                                        TableSettings.defaults(IcebergWriteOptions.defaults()),
                                        IcebergWriteOptions.defaults(),
                                        2));
        assertEquals(IcebergErrorCode.ICEBERG_PRIMARY_KEY_INVALID, ex.getErrorCode());

        TapTable complexPkTable = new TapTable("bad2", "bad2");
        LinkedHashMap<String, TapField> complexFields = new LinkedHashMap<>();
        TapField mapPk = new TapField("meta", "MAP").isPrimaryKey(true);
        mapPk.setTapType(new TapMap());
        complexFields.put("meta", mapPk);
        complexPkTable.setNameFieldMap(complexFields);

        IcebergConnectorException ex2 =
                assertThrows(
                        IcebergConnectorException.class,
                        () ->
                                TapSchemaMapper.toIcebergSchema(
                                        complexPkTable,
                                        TableSettings.defaults(IcebergWriteOptions.defaults()),
                                        IcebergWriteOptions.defaults(),
                                        2));
        assertEquals(IcebergErrorCode.ICEBERG_PRIMARY_KEY_INVALID, ex2.getErrorCode());
        assertNotNull(ex2.getMessage());
    }

    @Test
    void convertsTapYearDateTimeAndUuidCorrectlyUnderNonUtcTimezone() {
        java.util.TimeZone prevTz = java.util.TimeZone.getDefault();
        java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Shanghai"));
        try {
            AtomicInteger idGen = new AtomicInteger(1);
            assertEquals(
                    Types.IntegerType.get(),
                    TapTypeMapper.toIcebergType(new io.tapdata.entity.schema.type.TapYear(), "YEAR", idGen));
            io.tapdata.entity.schema.value.TapYearValue yearVal =
                    new io.tapdata.entity.schema.value.TapYearValue(2026);
            assertEquals(
                    2026,
                    TapTypeMapper.convertValue("yr", Types.IntegerType.get(), yearVal.getValue()));

            io.tapdata.entity.schema.value.DateTime sqlDateDt =
                    new io.tapdata.entity.schema.value.DateTime(java.sql.Date.valueOf("2026-12-13"));
            assertEquals(
                    LocalDate.of(2026, 12, 13),
                    TapTypeMapper.convertValue("d", Types.DateType.get(), sqlDateDt));

            io.tapdata.entity.schema.value.DateTime sqlTimeDt =
                    new io.tapdata.entity.schema.value.DateTime(java.sql.Time.valueOf("12:34:56"));
            assertEquals(
                    LocalTime.of(12, 34, 56),
                    TapTypeMapper.convertValue("t", Types.TimeType.get(), sqlTimeDt));

            io.tapdata.entity.schema.value.DateTime strTimeDt =
                    io.tapdata.entity.schema.value.DateTime.withTimeStr("08:15:30.123");
            assertEquals(
                    LocalTime.of(8, 15, 30, 123_000_000),
                    TapTypeMapper.convertValue("t2", Types.TimeType.get(), strTimeDt));

            io.tapdata.entity.schema.value.DateTime tsDt =
                    new io.tapdata.entity.schema.value.DateTime(
                            java.sql.Timestamp.valueOf("2026-12-13 12:34:56"));
            assertEquals(
                    LocalDateTime.of(2026, 12, 13, 12, 34, 56),
                    TapTypeMapper.convertValue("ts", Types.TimestampType.withoutZone(), tsDt));

            java.util.UUID expectedUuid = java.util.UUID.randomUUID();
            assertEquals(
                    expectedUuid,
                    TapTypeMapper.convertValue("u", Types.UUIDType.get(), expectedUuid.toString()));

            // Verify IcebergConnector registers codecs for TapYearValue/TapDateValue/TapTimeValue/TapDateTimeValue
            io.tapdata.connector.iceberg.IcebergConnector connector =
                    new io.tapdata.connector.iceberg.IcebergConnector();
            io.tapdata.entity.codec.TapCodecsRegistry registry =
                    io.tapdata.entity.codec.TapCodecsRegistry.create();
            connector.registerCapabilities(
                    new io.tapdata.pdk.apis.functions.ConnectorFunctions(), registry);
            assertEquals(
                    2026,
                    registry.getCustomFromTapValueCodec(io.tapdata.entity.schema.value.TapYearValue.class)
                            .fromTapValue(yearVal));
            io.tapdata.entity.schema.value.TapTimeValue tv =
                    new io.tapdata.entity.schema.value.TapTimeValue(sqlTimeDt);
            tv.setOriginValue(java.sql.Time.valueOf("12:34:56"));
            assertEquals(
                    LocalTime.of(12, 34, 56),
                    registry.getCustomFromTapValueCodec(io.tapdata.entity.schema.value.TapTimeValue.class)
                            .fromTapValue(tv));
        } finally {
            java.util.TimeZone.setDefault(prevTz);
        }
    }

    @Test
    void roundTripsAllSupportedTypesIncludingUuidFixedNestedAndV3NanoThroughParquet(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path tempDir) throws Exception {
        try (io.tapdata.connector.iceberg.catalog.CatalogHandle handle =
                io.tapdata.connector.iceberg.TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Types.StructType nestedStruct =
                    Types.StructType.of(
                            Types.NestedField.optional(101, "a", Types.StringType.get()),
                            Types.NestedField.optional(102, "b", Types.IntegerType.get()));
            Schema schema =
                    new Schema(
                            java.util.List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "flag", Types.BooleanType.get()),
                                    Types.NestedField.optional(3, "i32", Types.IntegerType.get()),
                                    Types.NestedField.optional(4, "f32", Types.FloatType.get()),
                                    Types.NestedField.optional(5, "f64", Types.DoubleType.get()),
                                    Types.NestedField.optional(6, "dec", Types.DecimalType.of(12, 2)),
                                    Types.NestedField.optional(7, "u64", Types.DecimalType.of(20, 0)),
                                    Types.NestedField.optional(8, "str", Types.StringType.get()),
                                    Types.NestedField.optional(9, "uid", Types.UUIDType.get()),
                                    Types.NestedField.optional(10, "bin", Types.BinaryType.get()),
                                    Types.NestedField.optional(11, "fix", Types.FixedType.ofLength(4)),
                                    Types.NestedField.optional(12, "dt", Types.DateType.get()),
                                    Types.NestedField.optional(13, "tm", Types.TimeType.get()),
                                    Types.NestedField.optional(14, "ts", Types.TimestampType.withoutZone()),
                                    Types.NestedField.optional(15, "tstz", Types.TimestampType.withZone()),
                                    Types.NestedField.optional(16, "ts_ns", Types.TimestampNanoType.withoutZone()),
                                    Types.NestedField.optional(
                                            17, "arr", Types.ListType.ofOptional(103, Types.LongType.get())),
                                    Types.NestedField.optional(
                                            18,
                                            "mp",
                                            Types.MapType.ofOptional(
                                                    104, 105, Types.StringType.get(), Types.IntegerType.get())),
                                    Types.NestedField.optional(19, "st", nestedStruct)),
                            java.util.Set.of(1));
            org.apache.iceberg.Table table =
                    io.tapdata.connector.iceberg.TestFixtures.createTableWithVersion(
                            handle,
                            "db",
                            "all_types_v3",
                            schema,
                            org.apache.iceberg.PartitionSpec.unpartitioned(),
                            3,
                            java.util.Map.of());
            io.tapdata.connector.iceberg.table.TableHandle th =
                    new io.tapdata.connector.iceberg.table.TableHandle(
                            org.apache.iceberg.catalog.TableIdentifier.of("db", "all_types_v3"), table);

            java.util.UUID uuid = java.util.UUID.randomUUID();
            io.tapdata.connector.iceberg.record.RowMapper mapper =
                    new io.tapdata.connector.iceberg.record.RowMapper();
            java.util.Map<String, Object> row1 = new java.util.LinkedHashMap<>();
            row1.put("id", 1L);
            row1.put("flag", true);
            row1.put("i32", 42);
            row1.put("f32", 1.5f);
            row1.put("f64", 2.25d);
            row1.put("dec", "12345.67");
            row1.put("u64", "18446744073709551615");
            row1.put("str", "hello");
            row1.put("uid", uuid.toString());
            row1.put("bin", new byte[] {1, 2, 3});
            row1.put("fix", new byte[] {9, 8, 7, 6});
            row1.put("dt", "2026-12-13");
            row1.put("tm", "12:34:56");
            row1.put("ts", LocalDateTime.of(2026, 12, 13, 10, 20, 30, 123_456_789));
            row1.put("tstz", OffsetDateTime.of(2026, 12, 13, 18, 0, 0, 0, ZoneOffset.ofHours(8)));
            row1.put("ts_ns", LocalDateTime.of(2026, 12, 13, 10, 20, 30, 123_456_789));
            row1.put("arr", java.util.List.of(10, 20));
            row1.put("mp", java.util.Map.of("k1", 7));
            row1.put("st", java.util.Map.of("a", "nested", "b", 99));

            io.tapdata.connector.iceberg.write.RecordAppendTaskWriter writer =
                    new io.tapdata.connector.iceberg.write.RecordAppendTaskWriter(
                            th, "job-types", 1L, IcebergWriteOptions.defaults());
            writer.write(mapper.toRecord(th, row1, java.util.Set.of()));
            writer.write(mapper.toRecord(th, java.util.Map.of("id", 2L), java.util.Set.of()));
            org.apache.iceberg.io.WriteResult wr = writer.complete();
            org.apache.iceberg.AppendFiles append = table.newAppend();
            for (org.apache.iceberg.DataFile df : wr.dataFiles()) {
                append.appendFile(df);
            }
            append.commit();

            java.util.List<org.apache.iceberg.data.Record> readBack =
                    io.tapdata.connector.iceberg.TestFixtures.readAllRows(table);
            assertEquals(2, readBack.size());
            org.apache.iceberg.data.Record rec =
                    readBack.stream().filter(r -> Long.valueOf(1L).equals(r.getField("id"))).findFirst().orElseThrow();
            assertEquals(true, rec.getField("flag"));
            assertEquals(42, rec.getField("i32"));
            assertEquals(1.5f, rec.getField("f32"));
            assertEquals(2.25d, rec.getField("f64"));
            assertEquals(new BigDecimal("12345.67"), rec.getField("dec"));
            assertEquals(new BigDecimal("18446744073709551615"), rec.getField("u64"));
            assertEquals("hello", rec.getField("str"));
            assertEquals(uuid, rec.getField("uid"));
            assertEquals(ByteBuffer.wrap(new byte[] {1, 2, 3}), rec.getField("bin"));
            org.junit.jupiter.api.Assertions.assertArrayEquals(
                    new byte[] {9, 8, 7, 6}, (byte[]) rec.getField("fix"));
            assertEquals(LocalDate.of(2026, 12, 13), rec.getField("dt"));
            assertEquals(LocalTime.of(12, 34, 56), rec.getField("tm"));
            assertEquals(123_456_000, ((LocalDateTime) rec.getField("ts")).getNano());
            assertEquals(
                    OffsetDateTime.of(2026, 12, 13, 10, 0, 0, 0, ZoneOffset.UTC),
                    rec.getField("tstz"));
            assertEquals(123_456_789, ((LocalDateTime) rec.getField("ts_ns")).getNano());
            assertEquals(java.util.List.of(10L, 20L), rec.getField("arr"));
            assertEquals(java.util.Map.of("k1", 7), rec.getField("mp"));
            org.apache.iceberg.data.Record stRec = (org.apache.iceberg.data.Record) rec.getField("st");
            assertEquals("nested", stRec.getField("a"));
            assertEquals(99, stRec.getField("b"));

            // Verify fromIcebergType coverage
            assertTrue(TapTypeMapper.fromIcebergType(Types.BooleanType.get()) instanceof TapBoolean);
            assertTrue(TapTypeMapper.fromIcebergType(Types.DateType.get()) instanceof TapDate);
            assertTrue(TapTypeMapper.fromIcebergType(Types.TimeType.get()) instanceof TapTime);
            assertTrue(TapTypeMapper.fromIcebergType(Types.TimestampType.withZone()) instanceof TapDateTime);
            assertTrue(TapTypeMapper.fromIcebergType(Types.ListType.ofOptional(1, Types.StringType.get())) instanceof TapArray);
            assertTrue(TapTypeMapper.fromIcebergType(nestedStruct) instanceof TapMap);
        }
    }
}
