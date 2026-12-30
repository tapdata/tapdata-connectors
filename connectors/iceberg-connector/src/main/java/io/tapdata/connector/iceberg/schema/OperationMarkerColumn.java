package io.tapdata.connector.iceberg.schema;

import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.Schema;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Manages V1 table system columns: mandatory operation marker ({@code _tapdata_op}) and optional
 * monotonic ordering helper ({@code _tapdata_op_ts}) (FR-005, FR-006, FR-022, Spec §8).
 */
public final class OperationMarkerColumn {

    public static final int ROW_INDEX_BITS = 24;
    public static final long MAX_ROWS_PER_COMMIT = 1L << ROW_INDEX_BITS;
    private static final long ROW_INDEX_MASK = MAX_ROWS_PER_COMMIT - 1L;

    private OperationMarkerColumn() {}

    /**
     * Computes a per-table, cross-micro-batch, cross-restart strictly monotonically increasing
     * 64-bit ordering sequence: {@code (commitSeq << 24) | (rowIndex & 0xFFFFFFL)}.
     */
    public static long encodeOrderSeq(long commitSeq, long rowIndex) {
        if (commitSeq < 1L) {
            throw new IllegalArgumentException("commitSeq must be >= 1, got: " + commitSeq);
        }
        if (rowIndex < 0L || rowIndex >= MAX_ROWS_PER_COMMIT) {
            throw new IllegalArgumentException(
                    "rowIndex must be in [0, " + MAX_ROWS_PER_COMMIT + "), got: " + rowIndex);
        }
        return (commitSeq << ROW_INDEX_BITS) | (rowIndex & ROW_INDEX_MASK);
    }

    public static Set<String> systemColumns(IcebergWriteOptions options, int formatVersion) {
        if (formatVersion != 1) {
            return Set.of();
        }
        Set<String> cols = new LinkedHashSet<>();
        cols.add(options.getV1OperationField());
        if (options.isV1OperationOrderEnabled()) {
            cols.add(options.getV1OperationOrderField());
        }
        return cols;
    }

    /**
     * Checks source column conflicts and evolves an existing V1 Iceberg table in a single
     * {@code updateSchema().commit()} if {@code _tapdata_op} or (when enabled)
     * {@code _tapdata_op_ts} is missing.
     */
    public static void ensureOnV1Table(
            TableHandle tableHandle, Set<String> sourceColumns, IcebergWriteOptions options) {
        if (tableHandle.formatVersion() != 1) {
            return;
        }
        String opCol = options.getV1OperationField();
        String orderCol = options.getV1OperationOrderField();
        boolean orderEnabled = options.isV1OperationOrderEnabled();

        if (orderEnabled && opCol.equals(orderCol)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                    "V1 operation field and order field cannot have the same name: " + opCol);
        }
        if (sourceColumns != null) {
            if (sourceColumns.contains(opCol)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                        "V1 operation marker column '" + opCol + "' conflicts with source column");
            }
            if (orderEnabled && sourceColumns.contains(orderCol)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                        "V1 operation order column '" + orderCol + "' conflicts with source column");
            }
        }

        tableHandle.refresh();
        Schema schema = tableHandle.schema();
        Types.NestedField existingOp = schema.findField(opCol);
        Types.NestedField existingOrder = orderEnabled ? schema.findField(orderCol) : null;

        if (existingOp != null && existingOp.type().typeId() != Type.TypeID.STRING) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                    "Existing V1 table column '"
                            + opCol
                            + "' has incompatible type "
                            + existingOp.type()
                            + " (expected string)");
        }
        if (orderEnabled
                && existingOrder != null
                && existingOrder.type().typeId() != Type.TypeID.LONG) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                    "Existing V1 table column '"
                            + orderCol
                            + "' has incompatible type "
                            + existingOrder.type()
                            + " (expected long)");
        }

        boolean needAddOp = existingOp == null;
        boolean needAddOrder = orderEnabled && existingOrder == null;
        if (!needAddOp && !needAddOrder) {
            return;
        }

        UpdateSchema update = tableHandle.table().updateSchema();
        if (needAddOp) {
            update.addColumn(opCol, Types.StringType.get());
        }
        if (needAddOrder) {
            update.addColumn(orderCol, Types.LongType.get());
        }
        update.commit();
        tableHandle.refresh();
    }
}
