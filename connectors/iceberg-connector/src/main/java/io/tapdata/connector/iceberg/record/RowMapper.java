package io.tapdata.connector.iceberg.record;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.schema.TapTypeMapper;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Converts Tapdata DML image maps into Iceberg {@link Record} ({@link GenericRecord}) instances.
 */
public class RowMapper {

    public Record toRecord(TableHandle target, Map<String, Object> image, Set<String> skipSystemColumns) {
        if (image == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                    "Required row image is missing for table " + target.id());
        }
        Schema schema = target.schema();
        GenericRecord record = GenericRecord.create(schema);
        for (Types.NestedField field : schema.columns()) {
            String name = field.name();
            if (skipSystemColumns != null && skipSystemColumns.contains(name)) {
                continue;
            }
            Object raw = image.get(name);
            Object converted = TapTypeMapper.convertValue(name, field.type(), raw);
            if (converted == null && field.isRequired()) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_PRIMARY_KEY_INVALID,
                        "Required/primary key column '" + name + "' cannot be null in table " + target.id());
            }
            record.setField(name, converted);
        }
        return record;
    }

    /**
     * Builds a key-only {@link Record} matching {@code deleteSchema}. Suitable for V2/V3
     * {@code DELETE} events even when the {@code before} image contains only primary key columns.
     */
    public Record toKeyRecord(TableHandle target, Schema deleteSchema, Map<String, Object> image) {
        if (image == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                    "Required before/after image for primary key extraction is missing for table "
                            + target.id());
        }
        GenericRecord keyRecord = GenericRecord.create(deleteSchema);
        for (Types.NestedField field : deleteSchema.columns()) {
            String name = field.name();
            if (!image.containsKey(name)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                        "Primary key column '" + name + "' is missing from image for table " + target.id());
            }
            Object raw = image.get(name);
            Object converted = TapTypeMapper.convertValue(name, field.type(), raw);
            if (converted == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_PRIMARY_KEY_INVALID,
                        "Primary key column '" + name + "' cannot be null for table " + target.id());
            }
            keyRecord.setField(name, converted);
        }
        return keyRecord;
    }

    /**
     * Returns {@code true} if {@code before} contains all primary key columns and at least one
     * primary key column value differs between {@code before} and {@code after}.
     */
    public boolean isPrimaryKeyChanged(
            TableHandle target,
            Set<String> primaryKeyNames,
            Map<String, Object> before,
            Map<String, Object> after) {
        if (before == null || before.isEmpty() || after == null || primaryKeyNames == null || primaryKeyNames.isEmpty()) {
            return false;
        }
        Schema schema = target.schema();
        for (String pk : primaryKeyNames) {
            if (!before.containsKey(pk)) {
                return false;
            }
            Types.NestedField field = schema.findField(pk);
            if (field == null) {
                continue;
            }
            Object beforeVal = TapTypeMapper.convertValue(pk, field.type(), before.get(pk));
            Object afterVal = TapTypeMapper.convertValue(pk, field.type(), after.get(pk));
            if (!Objects.equals(beforeVal, afterVal)) {
                return true;
            }
        }
        return false;
    }
}
