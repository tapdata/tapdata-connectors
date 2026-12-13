package io.tapdata.connector.iceberg.schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapBoolean;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.type.TapYear;
import io.tapdata.entity.schema.value.DateTime;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Centralized Tapdata ↔ Apache Iceberg type mapping and value conversion (FR-010, Spec §13).
 */
public final class TapTypeMapper {

    private static final int MAX_DECIMAL_PRECISION = 38;
    private static final BigInteger MAX_LONG_BI = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger MIN_LONG_BI = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger MAX_INT_BI = BigInteger.valueOf(Integer.MAX_VALUE);
    private static final BigInteger MIN_INT_BI = BigInteger.valueOf(Integer.MIN_VALUE);
    private static final ObjectMapper JSON = new ObjectMapper();

    private TapTypeMapper() {}

    public static Type toIcebergType(TapField field, AtomicInteger idGen) {
        if (field == null) {
            return Types.StringType.get();
        }
        return toIcebergType(field.getTapType(), field.getDataType(), idGen);
    }

    public static Type toIcebergType(TapType tapType, String rawDataType, AtomicInteger idGen) {
        if (tapType == null) {
            return mapByRawDataType(rawDataType);
        }
        if (tapType instanceof TapBoolean) {
            return Types.BooleanType.get();
        }
        if (tapType instanceof TapNumber) {
            return mapNumber((TapNumber) tapType, rawDataType);
        }
        if (tapType instanceof TapString) {
            return Types.StringType.get();
        }
        if (tapType instanceof TapBinary) {
            return Types.BinaryType.get();
        }
        if (tapType instanceof TapYear) {
            return Types.IntegerType.get();
        }
        if (tapType instanceof TapDate) {
            return Types.DateType.get();
        }
        if (tapType instanceof TapTime) {
            return Types.TimeType.get();
        }
        if (tapType instanceof TapDateTime) {
            TapDateTime dt = (TapDateTime) tapType;
            return Boolean.TRUE.equals(dt.getWithTimeZone())
                    ? Types.TimestampType.withZone()
                    : Types.TimestampType.withoutZone();
        }
        if (tapType instanceof TapArray) {
            int elemId = idGen.getAndIncrement();
            return Types.ListType.ofOptional(elemId, Types.StringType.get());
        }
        if (tapType instanceof TapMap) {
            int keyId = idGen.getAndIncrement();
            int valId = idGen.getAndIncrement();
            return Types.MapType.ofOptional(keyId, valId, Types.StringType.get(), Types.StringType.get());
        }
        return Types.StringType.get();
    }

    private static Type mapNumber(TapNumber number, String rawDataType) {
        String upper = rawDataType == null ? "" : rawDataType.trim().toUpperCase(Locale.ROOT);
        if (upper.startsWith("BIT") && (number.getBit() == null || number.getBit() <= 1)) {
            return Types.BooleanType.get();
        }
        if (upper.startsWith("FLOAT") || upper.startsWith("REAL")) {
            return Types.FloatType.get();
        }
        if (upper.startsWith("DOUBLE")) {
            return Types.DoubleType.get();
        }
        Integer precision = number.getPrecision();
        Integer scale = number.getScale();
        boolean fixed = Boolean.TRUE.equals(number.getFixed());
        if (fixed
                || upper.startsWith("DECIMAL")
                || upper.startsWith("NUMERIC")
                || upper.startsWith("NUMBER")
                || (scale != null && scale > 0)) {
            int p = precision != null ? precision : 38;
            int s = scale != null ? scale : 0;
            if (p <= 0 || p > MAX_DECIMAL_PRECISION || s < 0 || s > p) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Decimal precision/scale out of Iceberg range (1..38): decimal(" + p + ", " + s + ")");
            }
            return Types.DecimalType.of(p, s);
        }
        if (upper.startsWith("BIGINT")) {
            if (Boolean.TRUE.equals(number.getUnsigned()) || upper.contains("UNSIGNED")) {
                return Types.DecimalType.of(20, 0);
            }
            return Types.LongType.get();
        }
        if (upper.startsWith("TINYINT") || upper.startsWith("SMALLINT") || upper.startsWith("MEDIUMINT")) {
            return Types.IntegerType.get();
        }
        if (upper.startsWith("INT")) {
            if (Boolean.TRUE.equals(number.getUnsigned()) || upper.contains("UNSIGNED")) {
                return Types.LongType.get();
            }
            return Types.IntegerType.get();
        }
        if (number.getMaxValue() != null) {
            BigDecimal max = number.getMaxValue();
            BigDecimal min = number.getMinValue() != null ? number.getMinValue() : BigDecimal.ZERO;
            if (max.scale() > 0 || min.scale() > 0) {
                return Types.DoubleType.get();
            }
            BigInteger maxBi = max.toBigInteger();
            BigInteger minBi = min.toBigInteger();
            if (maxBi.compareTo(MAX_INT_BI) <= 0 && minBi.compareTo(MIN_INT_BI) >= 0) {
                return Types.IntegerType.get();
            }
            if (maxBi.compareTo(MAX_LONG_BI) <= 0 && minBi.compareTo(MIN_LONG_BI) >= 0) {
                return Types.LongType.get();
            }
            return Types.DecimalType.of(20, 0);
        }
        Integer bit = number.getBit();
        if (bit != null) {
            if (bit <= 32) {
                return Boolean.TRUE.equals(number.getUnsigned())
                        ? Types.LongType.get()
                        : Types.IntegerType.get();
            }
            if (bit <= 64) {
                return Boolean.TRUE.equals(number.getUnsigned())
                        ? Types.DecimalType.of(20, 0)
                        : Types.LongType.get();
            }
        }
        return Types.LongType.get();
    }

    private static Type mapByRawDataType(String rawDataType) {
        if (rawDataType == null) {
            return Types.StringType.get();
        }
        String upper = rawDataType.trim().toUpperCase(Locale.ROOT);
        if (upper.startsWith("BOOL") || upper.equals("BIT")) {
            return Types.BooleanType.get();
        }
        if (upper.startsWith("TINYINT") || upper.startsWith("SMALLINT") || upper.startsWith("INT")) {
            return Types.IntegerType.get();
        }
        if (upper.startsWith("BIGINT")) {
            return upper.contains("UNSIGNED") ? Types.DecimalType.of(20, 0) : Types.LongType.get();
        }
        if (upper.startsWith("FLOAT")) {
            return Types.FloatType.get();
        }
        if (upper.startsWith("DOUBLE")) {
            return Types.DoubleType.get();
        }
        if (upper.startsWith("BINARY") || upper.startsWith("VARBINARY") || upper.startsWith("BLOB")) {
            return Types.BinaryType.get();
        }
        if (upper.startsWith("YEAR")) {
            return Types.IntegerType.get();
        }
        if (upper.equals("UUID")) {
            return Types.UUIDType.get();
        }
        if (upper.equals("DATE")) {
            return Types.DateType.get();
        }
        if (upper.equals("TIME")) {
            return Types.TimeType.get();
        }
        if (upper.startsWith("TIMESTAMPTZ")) {
            return Types.TimestampType.withZone();
        }
        if (upper.startsWith("TIMESTAMP") || upper.startsWith("DATETIME")) {
            return Types.TimestampType.withoutZone();
        }
        return Types.StringType.get();
    }

    public static void validateSupportedColumnType(String fieldName, Type type) {
        if (type == null) {
            return;
        }
        switch (type.typeId()) {
            case BOOLEAN:
            case INTEGER:
            case LONG:
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
            case STRING:
            case UUID:
            case BINARY:
            case FIXED:
            case DATE:
            case TIME:
            case TIMESTAMP:
            case TIMESTAMP_NANO:
                return;
            case LIST:
                validateSupportedColumnType(fieldName + "[]", type.asListType().elementType());
                return;
            case MAP:
                validateSupportedColumnType(fieldName + ".key", type.asMapType().keyType());
                validateSupportedColumnType(fieldName + ".value", type.asMapType().valueType());
                return;
            case STRUCT:
                for (Types.NestedField f : type.asStructType().fields()) {
                    validateSupportedColumnType(fieldName + "." + f.name(), f.type());
                }
                return;
            default:
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Unsupported Iceberg column type '" + type + "' for field '" + fieldName + "'");
        }
    }

    public static void validatePrimaryKeyType(String fieldName, Type type) {
        if (type == null || !type.isPrimitiveType()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_PRIMARY_KEY_INVALID,
                    "Primary key column '" + fieldName + "' must be a primitive type, got: " + type);
        }
        if (type.typeId() == Type.TypeID.FLOAT || type.typeId() == Type.TypeID.DOUBLE) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_PRIMARY_KEY_INVALID,
                    "Primary key column '" + fieldName + "' cannot be float or double: " + type);
        }
    }

    /**
     * Converts a Tapdata runtime value into the Java representation expected by Iceberg
     * {@link GenericRecord} for the target {@link Type}.
     */
    @SuppressWarnings("unchecked")
    public static Object convertValue(String fieldName, Type targetType, Object raw) {
        if (raw == null) {
            return null;
        }
        switch (targetType.typeId()) {
            case BOOLEAN:
                return toBoolean(fieldName, raw);
            case INTEGER:
                return toInteger(fieldName, raw);
            case LONG:
                return toLong(fieldName, raw);
            case FLOAT:
                return toFloat(fieldName, raw);
            case DOUBLE:
                return toDouble(fieldName, raw);
            case DECIMAL:
                return toDecimal(fieldName, (Types.DecimalType) targetType, raw);
            case STRING:
                return toStringValue(raw);
            case UUID:
                return toUuid(fieldName, raw);
            case BINARY:
                return toByteBuffer(fieldName, raw);
            case FIXED:
                return toFixedBytes(fieldName, (Types.FixedType) targetType, raw);
            case DATE:
                return toLocalDate(fieldName, raw);
            case TIME:
                return toLocalTime(fieldName, raw);
            case TIMESTAMP:
                return toTimestamp(fieldName, (Types.TimestampType) targetType, raw);
            case TIMESTAMP_NANO:
                return toTimestampNano(fieldName, (Types.TimestampNanoType) targetType, raw);
            case LIST:
                return toList(fieldName, (Types.ListType) targetType, raw);
            case MAP:
                return toMap(fieldName, (Types.MapType) targetType, raw);
            case STRUCT:
                return toStruct(fieldName, (Types.StructType) targetType, raw);
            default:
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Unsupported Iceberg column type '" + targetType + "' for field '" + fieldName + "'");
        }
    }

    private static Boolean toBoolean(String fieldName, Object raw) {
        if (raw instanceof Boolean) {
            return (Boolean) raw;
        }
        if (raw instanceof Number) {
            return ((Number) raw).longValue() != 0L;
        }
        if (raw instanceof byte[]) {
            byte[] b = (byte[]) raw;
            return b.length > 0 && b[b.length - 1] != 0;
        }
        String s = raw.toString().trim().toLowerCase(Locale.ROOT);
        if ("true".equals(s) || "1".equals(s)) {
            return Boolean.TRUE;
        }
        if ("false".equals(s) || "0".equals(s)) {
            return Boolean.FALSE;
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                "Cannot convert field '" + fieldName + "' value to boolean: " + raw);
    }

    private static Integer toInteger(String fieldName, Object raw) {
        if (raw instanceof DateTime) {
            return extractYear((DateTime) raw);
        }
        BigInteger bi = toBigIntegerExact(fieldName, raw);
        if (bi.compareTo(MIN_INT_BI) < 0 || bi.compareTo(MAX_INT_BI) > 0) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' overflows int range: " + raw);
        }
        return bi.intValue();
    }

    private static Long toLong(String fieldName, Object raw) {
        BigInteger bi = toBigIntegerExact(fieldName, raw);
        if (bi.compareTo(MIN_LONG_BI) < 0 || bi.compareTo(MAX_LONG_BI) > 0) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' overflows long range: " + raw);
        }
        return bi.longValue();
    }

    private static BigInteger toBigIntegerExact(String fieldName, Object raw) {
        try {
            if (raw instanceof Byte || raw instanceof Short || raw instanceof Integer || raw instanceof Long) {
                return BigInteger.valueOf(((Number) raw).longValue());
            }
            if (raw instanceof BigInteger) {
                return (BigInteger) raw;
            }
            if (raw instanceof BigDecimal) {
                return ((BigDecimal) raw).toBigIntegerExact();
            }
            return new BigDecimal(raw.toString().trim()).toBigIntegerExact();
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' is not a valid integer value: " + raw,
                    e);
        }
    }

    private static Float toFloat(String fieldName, Object raw) {
        float val;
        if (raw instanceof Number) {
            val = ((Number) raw).floatValue();
        } else {
            try {
                val = Float.parseFloat(raw.toString().trim());
            } catch (NumberFormatException e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' is not a valid float: " + raw,
                        e);
            }
        }
        return Float.isNaN(val) ? null : val;
    }

    private static Double toDouble(String fieldName, Object raw) {
        double val;
        if (raw instanceof Number) {
            val = ((Number) raw).doubleValue();
        } else {
            try {
                val = Double.parseDouble(raw.toString().trim());
            } catch (NumberFormatException e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' is not a valid double: " + raw,
                        e);
            }
        }
        return Double.isNaN(val) ? null : val;
    }

    private static BigDecimal toDecimal(String fieldName, Types.DecimalType type, Object raw) {
        BigDecimal bd;
        try {
            if (raw instanceof BigDecimal) {
                bd = (BigDecimal) raw;
            } else if (raw instanceof BigInteger) {
                bd = new BigDecimal((BigInteger) raw);
            } else if (raw instanceof Byte || raw instanceof Short || raw instanceof Integer || raw instanceof Long) {
                bd = BigDecimal.valueOf(((Number) raw).longValue());
            } else {
                bd = new BigDecimal(raw.toString().trim());
            }
        } catch (NumberFormatException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' is not a valid decimal: " + raw,
                    e);
        }
        if (type.precision() > MAX_DECIMAL_PRECISION) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' decimal precision exceeds 38: " + type.precision());
        }
        BigDecimal scaled = bd.setScale(type.scale(), RoundingMode.HALF_UP);
        int integerDigits = scaled.precision() - scaled.scale();
        int maxIntegerDigits = type.precision() - type.scale();
        if (integerDigits > maxIntegerDigits) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' overflows " + type + ": " + raw);
        }
        return scaled;
    }

    private static String toStringValue(Object raw) {
        if (raw instanceof String) {
            return (String) raw;
        }
        if (raw instanceof Map || raw instanceof List) {
            try {
                return JSON.writeValueAsString(raw);
            } catch (JsonProcessingException e) {
                return raw.toString();
            }
        }
        return raw.toString();
    }

    private static UUID toUuid(String fieldName, Object raw) {
        if (raw instanceof UUID) {
            return (UUID) raw;
        }
        if (raw instanceof byte[]) {
            byte[] bytes = (byte[]) raw;
            if (bytes.length != 16) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' UUID byte[] must be 16 bytes, got " + bytes.length);
            }
            ByteBuffer bb = ByteBuffer.wrap(bytes);
            return new UUID(bb.getLong(), bb.getLong());
        }
        if (raw instanceof ByteBuffer) {
            ByteBuffer bb = ((ByteBuffer) raw).duplicate();
            if (bb.remaining() != 16) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' UUID ByteBuffer must be 16 bytes, got " + bb.remaining());
            }
            return new UUID(bb.getLong(), bb.getLong());
        }
        try {
            return UUID.fromString(raw.toString().trim());
        } catch (IllegalArgumentException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' invalid UUID: " + raw,
                    e);
        }
    }

    public static int extractYear(DateTime dt) {
        ZoneId zone = dt.getTimeZone() != null ? dt.getTimeZone().toZoneId() : ZoneId.systemDefault();
        return dt.toInstant().atZone(zone).getYear();
    }

    private static ByteBuffer toByteBuffer(String fieldName, Object raw) {
        if (raw instanceof ByteBuffer) {
            return ((ByteBuffer) raw).duplicate();
        }
        if (raw instanceof byte[]) {
            return ByteBuffer.wrap((byte[]) raw);
        }
        if (raw instanceof String) {
            return ByteBuffer.wrap(((String) raw).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                "Cannot convert field '" + fieldName + "' to binary: " + raw.getClass().getName());
    }

    private static byte[] toFixedBytes(String fieldName, Types.FixedType type, Object raw) {
        byte[] bytes;
        if (raw instanceof byte[]) {
            bytes = (byte[]) raw;
        } else if (raw instanceof ByteBuffer) {
            ByteBuffer dup = ((ByteBuffer) raw).duplicate();
            bytes = new byte[dup.remaining()];
            dup.get(bytes);
        } else {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Cannot convert field '" + fieldName + "' to fixed(" + type.length() + ")");
        }
        if (bytes.length != type.length()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' fixed length mismatch: expected "
                            + type.length() + ", got " + bytes.length);
        }
        return bytes;
    }

    private static ZoneId resolveDateZone(DateTime dt) {
        if (dt.getTimeZone() != null) {
            return dt.getTimeZone().toZoneId();
        }
        // DateTime(java.sql.Date) (originType=40) and DateTime(java.util.Date) (30) store local midnight epoch.
        int origin = dt.getOriginType();
        if (origin == 40 || origin == 30) {
            return ZoneId.systemDefault();
        }
        return ZoneOffset.UTC;
    }

    private static ZoneId resolveTimestampZone(DateTime dt) {
        if (dt.getTimeZone() != null) {
            return dt.getTimeZone().toZoneId();
        }
        // DateTime(java.sql.Timestamp) (originType=60) stores JVM-local wall clock via Timestamp.getTime().
        if (dt.getOriginType() == 60) {
            return ZoneId.systemDefault();
        }
        return ZoneOffset.UTC;
    }

    private static LocalDate toLocalDate(String fieldName, Object raw) {
        if (raw instanceof LocalDate) {
            return (LocalDate) raw;
        }
        if (raw instanceof Date) {
            return ((Date) raw).toLocalDate();
        }
        if (raw instanceof DateTime) {
            DateTime dt = (DateTime) raw;
            if (dt.isContainsIllegal()) {
                return null;
            }
            ZoneId zone = resolveDateZone(dt);
            return dt.toInstant().atZone(zone).toLocalDate();
        }
        if (raw instanceof Number) {
            return LocalDate.ofEpochDay(((Number) raw).longValue());
        }
        if (raw instanceof String) {
            String s = ((String) raw).trim();
            if (s.startsWith("0000-00-00")) {
                return null;
            }
            try {
                return LocalDate.parse(s);
            } catch (DateTimeParseException e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' invalid date: " + raw,
                        e);
            }
        }
        if (raw instanceof java.util.Date) {
            return ((java.util.Date) raw).toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                "Field '" + fieldName + "' unsupported date value: " + raw);
    }

    private static LocalTime toLocalTime(String fieldName, Object raw) {
        if (raw instanceof LocalTime) {
            return (LocalTime) raw;
        }
        if (raw instanceof Time) {
            return ((Time) raw).toLocalTime();
        }
        if (raw instanceof Number) {
            long microsOrMillis = ((Number) raw).longValue();
            // Reject negative or >= 24h (86_400_000_000 micros)
            if (microsOrMillis < 0L || microsOrMillis >= 86_400_000_000L) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' TIME out of [00:00:00, 24:00:00) range: " + raw);
            }
            return LocalTime.ofNanoOfDay(microsOrMillis * 1_000L);
        }
        if (raw instanceof DateTime) {
            DateTime dt = (DateTime) raw;
            if (dt.isContainsIllegal()) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' TIME contains illegal value");
            }
            // DateTime(java.sql.Time) sets originType=50 with epoch seconds anchored to 1970-01-01 in JVM/declared zone;
            // DateTime.withTimeStr sets originType=1 (NONE) with raw seconds-of-day.
            if (dt.getOriginType() == 50) {
                ZoneId zone = dt.getTimeZone() != null ? dt.getTimeZone().toZoneId() : ZoneId.systemDefault();
                return dt.toInstant().atZone(zone).toLocalTime();
            }
            long sec = dt.getSeconds();
            long nano = dt.getNano();
            if (sec < 0L || sec >= 86_400L || nano < 0L || nano >= 1_000_000_000L) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' TIME out of [00:00:00, 24:00:00) range: sec=" + sec);
            }
            return LocalTime.ofNanoOfDay(sec * 1_000_000_000L + nano);
        }
        if (raw instanceof String) {
            String s = ((String) raw).trim();
            if (s.startsWith("-")) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' negative TIME is not supported by Iceberg: " + raw);
            }
            try {
                return LocalTime.parse(s);
            } catch (DateTimeParseException e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                        "Field '" + fieldName + "' TIME out of [00:00:00, 24:00:00) range: " + raw,
                        e);
            }
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                "Field '" + fieldName + "' unsupported time value: " + raw);
    }

    private static Object toTimestamp(String fieldName, Types.TimestampType type, Object raw) {
        if (type.shouldAdjustToUTC()) {
            OffsetDateTime odt = toOffsetDateTime(fieldName, raw);
            return odt == null ? null : truncateToMicros(odt);
        } else {
            LocalDateTime ldt = toLocalDateTime(fieldName, raw);
            return ldt == null ? null : truncateToMicros(ldt);
        }
    }

    private static Object toTimestampNano(String fieldName, Types.TimestampNanoType type, Object raw) {
        // Existing V3 nanosecond columns preserve nanosecond precision without truncation.
        if (type.shouldAdjustToUTC()) {
            return toOffsetDateTime(fieldName, raw);
        } else {
            return toLocalDateTime(fieldName, raw);
        }
    }

    private static LocalDateTime truncateToMicros(LocalDateTime ldt) {
        int truncatedNanos = (ldt.getNano() / 1_000) * 1_000;
        return ldt.withNano(truncatedNanos);
    }

    private static OffsetDateTime truncateToMicros(OffsetDateTime odt) {
        int truncatedNanos = (odt.getNano() / 1_000) * 1_000;
        return odt.withNano(truncatedNanos);
    }

    private static LocalDateTime toLocalDateTime(String fieldName, Object raw) {
        if (raw instanceof LocalDateTime) {
            return (LocalDateTime) raw;
        }
        if (raw instanceof OffsetDateTime) {
            return ((OffsetDateTime) raw).toLocalDateTime();
        }
        if (raw instanceof ZonedDateTime) {
            return ((ZonedDateTime) raw).toLocalDateTime();
        }
        if (raw instanceof Instant) {
            return LocalDateTime.ofInstant((Instant) raw, ZoneOffset.UTC);
        }
        if (raw instanceof Timestamp) {
            return ((Timestamp) raw).toLocalDateTime();
        }
        if (raw instanceof DateTime) {
            DateTime dt = (DateTime) raw;
            if (dt.isContainsIllegal()) {
                return null;
            }
            ZoneId zone = resolveTimestampZone(dt);
            return LocalDateTime.ofInstant(dt.toInstant(), zone);
        }
        if (raw instanceof java.util.Date) {
            return LocalDateTime.ofInstant(((java.util.Date) raw).toInstant(), ZoneOffset.UTC);
        }
        if (raw instanceof String) {
            String s = ((String) raw).trim();
            if (s.startsWith("0000-00-00")) {
                return null;
            }
            try {
                return LocalDateTime.parse(s.replace(' ', 'T'));
            } catch (DateTimeParseException e) {
                try {
                    return OffsetDateTime.parse(s).toLocalDateTime();
                } catch (DateTimeParseException e2) {
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                            "Field '" + fieldName + "' invalid timestamp: " + raw,
                            e2);
                }
            }
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                "Field '" + fieldName + "' unsupported timestamp value: " + raw);
    }

    private static OffsetDateTime toOffsetDateTime(String fieldName, Object raw) {
        if (raw instanceof OffsetDateTime) {
            return ((OffsetDateTime) raw).withOffsetSameInstant(ZoneOffset.UTC);
        }
        if (raw instanceof ZonedDateTime) {
            return ((ZonedDateTime) raw).toOffsetDateTime().withOffsetSameInstant(ZoneOffset.UTC);
        }
        if (raw instanceof Instant) {
            return ((Instant) raw).atOffset(ZoneOffset.UTC);
        }
        if (raw instanceof LocalDateTime) {
            return ((LocalDateTime) raw).atOffset(ZoneOffset.UTC);
        }
        if (raw instanceof Timestamp) {
            return ((Timestamp) raw).toInstant().atOffset(ZoneOffset.UTC);
        }
        if (raw instanceof DateTime) {
            DateTime dt = (DateTime) raw;
            if (dt.isContainsIllegal()) {
                return null;
            }
            return dt.toInstant().atOffset(ZoneOffset.UTC);
        }
        if (raw instanceof java.util.Date) {
            return ((java.util.Date) raw).toInstant().atOffset(ZoneOffset.UTC);
        }
        if (raw instanceof String) {
            String s = ((String) raw).trim();
            if (s.startsWith("0000-00-00")) {
                return null;
            }
            try {
                return OffsetDateTime.parse(s).withOffsetSameInstant(ZoneOffset.UTC);
            } catch (DateTimeParseException e) {
                try {
                    return LocalDateTime.parse(s.replace(' ', 'T')).atOffset(ZoneOffset.UTC);
                } catch (DateTimeParseException e2) {
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                            "Field '" + fieldName + "' invalid timestamptz: " + raw,
                            e2);
                }
            }
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                "Field '" + fieldName + "' unsupported timestamptz value: " + raw);
    }

    private static List<Object> toList(String fieldName, Types.ListType type, Object raw) {
        if (!(raw instanceof List)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' expected List, got: " + raw.getClass().getName());
        }
        List<?> source = (List<?>) raw;
        List<Object> out = new ArrayList<>(source.size());
        for (Object item : source) {
            out.add(convertValue(fieldName + "[]", type.elementType(), item));
        }
        return out;
    }

    private static Map<Object, Object> toMap(String fieldName, Types.MapType type, Object raw) {
        if (!(raw instanceof Map)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' expected Map, got: " + raw.getClass().getName());
        }
        Map<?, ?> source = (Map<?, ?>) raw;
        Map<Object, Object> out = new LinkedHashMap<>(source.size());
        for (Map.Entry<?, ?> entry : source.entrySet()) {
            Object k = convertValue(fieldName + ".key", type.keyType(), entry.getKey());
            Object v = convertValue(fieldName + ".value", type.valueType(), entry.getValue());
            out.put(k, v);
        }
        return out;
    }

    private static GenericRecord toStruct(String fieldName, Types.StructType type, Object raw) {
        if (!(raw instanceof Map)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_VALUE_OUT_OF_RANGE,
                    "Field '" + fieldName + "' expected Map for struct, got: " + raw.getClass().getName());
        }
        Map<?, ?> source = (Map<?, ?>) raw;
        GenericRecord record = GenericRecord.create(type);
        for (Types.NestedField field : type.fields()) {
            Object val = source.get(field.name());
            record.setField(field.name(), convertValue(fieldName + "." + field.name(), field.type(), val));
        }
        return record;
    }

    public static TapType fromIcebergType(Type type) {
        if (type == null) {
            return new TapString();
        }
        switch (type.typeId()) {
            case BOOLEAN:
                return new TapBoolean();
            case INTEGER:
                return new TapNumber().bit(32);
            case LONG:
                return new TapNumber().bit(64);
            case FLOAT:
            case DOUBLE:
                return new TapNumber().fixed(false);
            case DECIMAL:
                Types.DecimalType dec = (Types.DecimalType) type;
                return new TapNumber().precision(dec.precision()).scale(dec.scale()).fixed(true);
            case BINARY:
            case FIXED:
                return new TapBinary();
            case DATE:
                return new TapDate();
            case TIME:
                return new TapTime();
            case TIMESTAMP:
                return new TapDateTime().withTimeZone(((Types.TimestampType) type).shouldAdjustToUTC());
            case TIMESTAMP_NANO:
                return new TapDateTime().withTimeZone(((Types.TimestampNanoType) type).shouldAdjustToUTC());
            case LIST:
                return new TapArray();
            case MAP:
            case STRUCT:
                return new TapMap();
            default:
                return new TapString();
        }
    }
}
