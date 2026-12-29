package io.tapdata.connector.iceberg.schema;

import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Pre-write admission checks for one event batch: resolves the primary key, validates the source-to-target
 * write schema, and rejects batches with mixed stages, foreign tables, or missing images before any row
 * is handed to a writer (Spec §6, FR-025).
 */
public final class WriteAdmissionValidator {

    private final IcebergConfig config;

    public WriteAdmissionValidator(IcebergConfig config) {
        this.config = config;
    }

    public static final class PrimaryKeyResolution {
        final Set<String> names;
        final Set<Integer> ids;

        PrimaryKeyResolution(Set<String> names, Set<Integer> ids) {
            this.names = names;
            this.ids = ids;
        }
    }

    public static final class BatchMetadata {
        final boolean cdc;
        final Set<String> sourceLanes;
        final Set<String> primaryKeyNames;
        final Set<Integer> primaryKeyFieldIds;

        BatchMetadata(
                boolean cdc,
                Set<String> sourceLanes,
                Set<String> primaryKeyNames,
                Set<Integer> primaryKeyFieldIds) {
            this.cdc = cdc;
            this.sourceLanes = sourceLanes;
            this.primaryKeyNames = primaryKeyNames;
            this.primaryKeyFieldIds = primaryKeyFieldIds;
        }

        public boolean isCdc() {
            return cdc;
        }

        public Set<String> getSourceLanes() {
            return sourceLanes;
        }

        public Set<String> getPrimaryKeyNames() {
            return primaryKeyNames;
        }

        public Set<Integer> getPrimaryKeyFieldIds() {
            return primaryKeyFieldIds;
        }
    }

    public BatchMetadata validate(
            List<TapRecordEvent> events,
            TapTable tapTable,
            TableHandle tableHandle,
            boolean offsetCallbackBound) {
        String expectedTable = tapTable.getName();
        int formatVersion = tableHandle.formatVersion();

        PrimaryKeyResolution pkRes = resolveAndValidatePrimaryKeys(tableHandle, tapTable);
        validateWriteSchemaCompatibility(tapTable, tableHandle, formatVersion);

        Set<String> systemColumns = OperationMarkerColumn.systemColumns(config.getWriteOptions(), formatVersion);
        Boolean isCdc = null;
        Set<String> sourceLanes = new LinkedHashSet<>();

        for (TapRecordEvent event : events) {
            if (event.getTableId() != null && !expectedTable.equals(event.getTableId())) {
                throw rejectBatch(
                        tableHandle.id(),
                        events.size(),
                        IcebergErrorCode.ICEBERG_BATCH_INVALID,
                        "Batch spans multiple tables: expected '"
                                + expectedTable
                                + "', found '"
                                + event.getTableId()
                                + "'");
            }

            Map<String, Object> info = event.getInfo();
            String stage =
                    normalizeSyncStage(
                            info == null ? null : info.get(TapRecordEvent.INFO_KEY_SYNC_STAGE));
            boolean eventCdc = "CDC".equals(stage);
            if (isCdc != null && isCdc != eventCdc) {
                throw rejectBatch(
                        tableHandle.id(),
                        events.size(),
                        IcebergErrorCode.ICEBERG_BATCH_INVALID,
                        "Batch mixes INITIAL_SYNC and CDC events");
            }
            isCdc = eventCdc;

            if (eventCdc) {
                String lane = extractFirstSourceLane(info.get(TapCallbackOffset.KEY_NODE_IDS));
                sourceLanes.add(lane);
                Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
                if (streamOffset != null) {
                    if (!(info.get(TapCallbackOffset.KEY_SOURCE_TIME) instanceof Long)) {
                        throw rejectBatch(
                                tableHandle.id(),
                                events.size(),
                                IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                                "Offset-bearing CDC DML requires a Long sourceTime");
                    }
                    if (!offsetCallbackBound) {
                        throw rejectBatch(
                                tableHandle.id(),
                                events.size(),
                                IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                                "Offset-bearing CDC DML requires bound flushOffsetCallback");
                    }
                }
            }

            if (event instanceof TapInsertRecordEvent) {
                if (((TapInsertRecordEvent) event).getAfter() == null) {
                    throw rejectBatch(
                            tableHandle.id(),
                            events.size(),
                            IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                            "TapInsertRecordEvent missing after image");
                }
            } else if (event instanceof TapUpdateRecordEvent) {
                TapUpdateRecordEvent update = (TapUpdateRecordEvent) event;
                Map<String, Object> after = update.getAfter();
                Map<String, Object> before = update.getBefore();
                if (after == null) {
                    throw rejectBatch(
                            tableHandle.id(),
                            events.size(),
                            IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                            "TapUpdateRecordEvent missing after image");
                }
                // An omitted nullable field is unknown. Only an explicit mapping can mean SQL NULL.
                for (Types.NestedField field : tableHandle.schema().columns()) {
                    String name = field.name();
                    if (!systemColumns.contains(name) && !after.containsKey(name)
                            && (before == null || !before.containsKey(name))) {
                        throw rejectBatch(
                                tableHandle.id(), events.size(), IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                                "Update column '" + name + "' missing from both before and after images");
                    }
                }
            } else if (event instanceof TapDeleteRecordEvent) {
                Map<String, Object> before = ((TapDeleteRecordEvent) event).getBefore();
                if (before == null) {
                    throw rejectBatch(
                            tableHandle.id(),
                            events.size(),
                            IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                            "TapDeleteRecordEvent missing before image");
                }
                if (formatVersion >= 2) {
                    for (String pk : pkRes.names) {
                        if (!before.containsKey(pk)) {
                            throw rejectBatch(
                                    tableHandle.id(),
                                    events.size(),
                                    IcebergErrorCode.ICEBERG_IMAGE_MISSING,
                                    "V2/V3 TapDeleteRecordEvent before image missing primary key '"
                                            + pk
                                            + "'");
                        }
                    }
                }
            }
        }

        return new BatchMetadata(Boolean.TRUE.equals(isCdc), sourceLanes, pkRes.names, pkRes.ids);
    }

    private PrimaryKeyResolution resolveAndValidatePrimaryKeys(
            TableHandle tableHandle, TapTable tapTable) {
        io.tapdata.connector.iceberg.config.TableSettings settings = config.tableSettingsFor(tapTable.getName());
        // Explicit table settings override table-registered identifier fields, matching connector-config.md & TapSchemaMapper.
        Set<String> pks = new LinkedHashSet<>();
        if (settings != null && !settings.getPrimaryKeys().isEmpty()) {
            pks.addAll(settings.getPrimaryKeys());
        }
        if (pks.isEmpty()) {
            pks.addAll(tableHandle.identifierFields());
        }
        if (pks.isEmpty()) {
            pks.addAll(TapSchemaMapper.resolvePrimaryKeys(tapTable, settings));
        }
        if (pks.isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_PRIMARY_KEY_MISSING,
                    "No primary key found for table " + tableHandle.id());
        }
        Schema schema = tableHandle.schema();
        Set<Integer> pkIds = new LinkedHashSet<>();
        for (String pk : pks) {
            Types.NestedField field = schema.findField(pk);
            if (field == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_PRIMARY_KEY_MISSING,
                        "Primary key column '" + pk + "' not found in Iceberg table " + tableHandle.id());
            }
            TapTypeMapper.validatePrimaryKeyType(pk, field.type());
            pkIds.add(field.fieldId());
        }
        if (tableHandle.formatVersion() >= 2) {
            TapSchemaMapper.validatePartitionSourcesSubsetOfPrimaryKeys(
                    schema, tableHandle.spec(), pkIds);
        }
        return new PrimaryKeyResolution(pks, pkIds);
    }

    private void validateWriteSchemaCompatibility(
            TapTable tapTable, TableHandle tableHandle, int formatVersion) {
        Schema tableSchema = tableHandle.schema();
        for (Types.NestedField col : tableSchema.columns()) {
            TapTypeMapper.validateSupportedColumnType(col.name(), col.type());
        }
        if (tapTable == null || tapTable.getNameFieldMap() == null || tapTable.getNameFieldMap().isEmpty()) {
            return;
        }
        Set<String> v1SysCols = OperationMarkerColumn.systemColumns(config.getWriteOptions(), formatVersion);
        AtomicInteger nestedIdGen =
                new AtomicInteger(Math.max(1000, tableSchema.highestFieldId() + 1));
        List<Types.NestedField> writeFields = new ArrayList<>();
        for (Types.NestedField col : tableSchema.columns()) {
            if (v1SysCols.contains(col.name())) {
                continue;
            }
            TapField tapField = tapTable.getNameFieldMap().get(col.name());
            if (tapField == null) {
                if (col.isRequired()) {
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_BATCH_INVALID,
                            "Source table '"
                                    + tapTable.getName()
                                    + "' missing required target column '"
                                    + col.name()
                                    + "' on table "
                                    + tableHandle.id());
                }
                continue;
            }
            Type sourceType = TapTypeMapper.toIcebergType(tapField, nestedIdGen);
            Type effectiveType = alignCompatibleTargetType(sourceType, col.type());
            writeFields.add(
                    col.isOptional()
                            ? Types.NestedField.optional(col.fieldId(), col.name(), effectiveType)
                            : Types.NestedField.required(col.fieldId(), col.name(), effectiveType));
        }
        try {
            TypeUtil.validateWriteSchema(tableSchema, new Schema(writeFields), false, false);
        } catch (IllegalArgumentException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Write schema incompatible with target table "
                            + tableHandle.id()
                            + ": "
                            + e.getMessage(),
                    e);
        }
    }

    private static Type alignCompatibleTargetType(Type sourceType, Type targetType) {
        if (sourceType.typeId() == Type.TypeID.LIST && targetType.typeId() == Type.TypeID.LIST) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.MAP
                && (targetType.typeId() == Type.TypeID.MAP || targetType.typeId() == Type.TypeID.STRUCT)) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.BINARY && targetType.typeId() == Type.TypeID.FIXED) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.STRING && targetType.typeId() == Type.TypeID.UUID) {
            return targetType;
        }
        if (sourceType.typeId() == Type.TypeID.TIMESTAMP
                && targetType.typeId() == Type.TypeID.TIMESTAMP_NANO
                && ((Types.TimestampType) sourceType).shouldAdjustToUTC()
                        == ((Types.TimestampNanoType) targetType).shouldAdjustToUTC()) {
            return targetType;
        }
        return sourceType;
    }

    public static String normalizeSyncStage(Object rawStage) {
        String stage;
        if (rawStage instanceof String) {
            stage = (String) rawStage;
        } else if (rawStage instanceof Enum) {
            stage = ((Enum<?>) rawStage).name();
        } else {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Event syncStage must be INITIAL_SYNC or CDC, got: " + rawStage);
        }
        if (!"INITIAL_SYNC".equals(stage) && !"CDC".equals(stage)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_BATCH_INVALID,
                    "Event syncStage must be INITIAL_SYNC or CDC, got: " + stage);
        }
        return stage;
    }

    public static String extractFirstSourceLane(Object nodeIds) {
        if (!(nodeIds instanceof List) || ((List<?>) nodeIds).isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                    "CDC event requires a non-empty nodeIds list");
        }
        Object first = ((List<?>) nodeIds).get(0);
        if (!(first instanceof String) || ((String) first).trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                    "CDC event requires a non-blank nodeIds[0]");
        }
        return ((String) first).trim();
    }

    private static IcebergConnectorException rejectBatch(
            TableIdentifier tableId, int batchSize, IcebergErrorCode code, String message) {
        return new IcebergConnectorException(code, message);
    }
}
