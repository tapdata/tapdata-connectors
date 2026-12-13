package io.tapdata.connector.iceberg.schema;

import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Pure mapping between Tapdata {@link TapTable} and Iceberg {@link Schema} / {@link PartitionSpec}.
 *
 * <p>Enforces Iceberg's {@code Schema.validateIdentifierField} contract: identifier (primary key)
 * columns are marked {@code required}, must be primitive, and must not be float/double.
 */
public final class TapSchemaMapper {

    private TapSchemaMapper() {}

    public static Schema toIcebergSchema(
            TapTable tapTable,
            TableSettings settings,
            IcebergWriteOptions options,
            int targetFormatVersion) {
        if (tapTable == null || tapTable.getNameFieldMap() == null || tapTable.getNameFieldMap().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "TapTable schema has no fields: " + (tapTable == null ? "null" : tapTable.getName()));
        }

        Set<String> primaryKeys = resolvePrimaryKeys(tapTable, settings);
        if (primaryKeys.isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_PRIMARY_KEY_MISSING,
                    "Table '" + tapTable.getName() + "' has no primary key defined");
        }

        if (targetFormatVersion == 1) {
            validateV1SystemFieldConflicts(tapTable.getNameFieldMap().keySet(), options);
        }

        AtomicInteger idGen = new AtomicInteger(1);
        List<Types.NestedField> fields = new ArrayList<>();
        Set<Integer> identifierFieldIds = new LinkedHashSet<>();

        for (Map.Entry<String, TapField> entry : tapTable.getNameFieldMap().entrySet()) {
            String colName = entry.getKey();
            TapField tapField = entry.getValue();
            int fieldId = idGen.getAndIncrement();
            Type icebergType = TapTypeMapper.toIcebergType(tapField, idGen);
            boolean isPk = primaryKeys.contains(colName);
            if (isPk) {
                TapTypeMapper.validatePrimaryKeyType(colName, icebergType);
                fields.add(Types.NestedField.required(fieldId, colName, icebergType));
                identifierFieldIds.add(fieldId);
            } else {
                fields.add(Types.NestedField.optional(fieldId, colName, icebergType));
            }
        }

        for (String pk : primaryKeys) {
            if (!tapTable.getNameFieldMap().containsKey(pk)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_PRIMARY_KEY_MISSING,
                        "Configured primary key column '" + pk + "' does not exist in table '" + tapTable.getName() + "'");
            }
        }

        if (targetFormatVersion == 1) {
            fields.add(
                    Types.NestedField.optional(
                            idGen.getAndIncrement(),
                            options.getV1OperationField(),
                            Types.StringType.get()));
            if (options.isV1OperationOrderEnabled()) {
                fields.add(
                        Types.NestedField.optional(
                                idGen.getAndIncrement(),
                                options.getV1OperationOrderField(),
                                Types.LongType.get()));
            }
        }

        return new Schema(fields, identifierFieldIds);
    }

    public static void validateV1SystemFieldConflicts(
            Set<String> sourceColumns, IcebergWriteOptions options) {
        if (sourceColumns.contains(options.getV1OperationField())) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                    "V1 operation marker column '"
                            + options.getV1OperationField()
                            + "' conflicts with an existing source column");
        }
        if (options.isV1OperationOrderEnabled()
                && sourceColumns.contains(options.getV1OperationOrderField())) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                    "V1 operation order column '"
                            + options.getV1OperationOrderField()
                            + "' conflicts with an existing source column");
        }
    }

    public static PartitionSpec toPartitionSpec(
            Schema schema, TableSettings settings, int formatVersion) {
        if (settings == null || settings.getPartitionSpecs().isEmpty()) {
            return PartitionSpec.unpartitioned();
        }
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        for (TableSettings.PartitionFieldSpec p : settings.getPartitionSpecs()) {
            if (schema.findField(p.getColumn()) == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                        "Partition column '" + p.getColumn() + "' does not exist in table schema");
            }
            switch (p.getTransform()) {
                case "identity":
                    builder.identity(p.getColumn());
                    break;
                case "years":
                    builder.year(p.getColumn());
                    break;
                case "months":
                    builder.month(p.getColumn());
                    break;
                case "days":
                    builder.day(p.getColumn());
                    break;
                case "hours":
                    builder.hour(p.getColumn());
                    break;
                case "bucket":
                    builder.bucket(p.getColumn(), p.getTransformArg());
                    break;
                case "truncate":
                    builder.truncate(p.getColumn(), p.getTransformArg());
                    break;
                default:
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                            "Unsupported partition transform: " + p.getTransform());
            }
        }
        PartitionSpec spec = builder.build();
        if (formatVersion >= 2) {
            validatePartitionSourcesSubsetOfPrimaryKeys(schema, spec, schema.identifierFieldIds());
        }
        return spec;
    }

    public static void validatePartitionSourcesSubsetOfPrimaryKeys(
            Schema schema, PartitionSpec spec, Set<Integer> primaryKeyFieldIds) {
        if (spec == null || spec.isUnpartitioned()) {
            return;
        }
        for (org.apache.iceberg.PartitionField pf : spec.fields()) {
            if (!primaryKeyFieldIds.contains(pf.sourceId())) {
                Types.NestedField sourceField = schema.findField(pf.sourceId());
                String colName = sourceField != null ? sourceField.name() : String.valueOf(pf.sourceId());
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_PARTITION_UPSERT_UNSUPPORTED,
                        "Partition source column '"
                                + colName
                                + "' must be part of the primary key for V2/V3 upsert");
            }
        }
    }

    public static Set<String> resolvePrimaryKeys(TapTable tapTable, TableSettings settings) {
        Set<String> result = new LinkedHashSet<>();
        if (settings != null && !settings.getPrimaryKeys().isEmpty()) {
            result.addAll(settings.getPrimaryKeys());
            return result;
        }
        if (tapTable != null && tapTable.getNameFieldMap() != null) {
            List<TapField> pkFields = new ArrayList<>();
            for (TapField field : tapTable.getNameFieldMap().values()) {
                if (Boolean.TRUE.equals(field.getPrimaryKey())) {
                    pkFields.add(field);
                }
            }
            pkFields.sort(
                    (a, b) -> {
                        Integer pa = a.getPrimaryKeyPos();
                        Integer pb = b.getPrimaryKeyPos();
                        if (pa == null && pb == null) {
                            return 0;
                        }
                        if (pa == null) {
                            return 1;
                        }
                        if (pb == null) {
                            return -1;
                        }
                        return Integer.compare(pa, pb);
                    });
            for (TapField f : pkFields) {
                result.add(f.getName());
            }
            if (result.isEmpty() && tapTable.getDefaultPrimaryKeys() != null) {
                result.addAll(tapTable.getDefaultPrimaryKeys());
            }
        }
        return result;
    }

    public static TapTable toTapTable(String tableName, Table icebergTable) {
        TapTable tapTable = new TapTable(tableName, tableName);
        Schema schema = icebergTable.schema();
        Set<String> idFields = schema.identifierFieldNames();
        LinkedHashMap<String, TapField> map = new LinkedHashMap<>();
        int pos = 1;
        int pkPos = 1;
        for (Types.NestedField field : schema.columns()) {
            TapField tapField = new TapField(field.name(), field.type().toString());
            tapField.setTapType(TapTypeMapper.fromIcebergType(field.type()));
            tapField.setNullable(field.isOptional());
            tapField.setPos(pos++);
            if (idFields.contains(field.name())) {
                tapField.setPrimaryKey(true);
                tapField.setPrimaryKeyPos(pkPos++);
            }
            map.put(field.name(), tapField);
        }
        tapTable.setNameFieldMap(map);
        return tapTable;
    }
}
