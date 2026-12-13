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
}
