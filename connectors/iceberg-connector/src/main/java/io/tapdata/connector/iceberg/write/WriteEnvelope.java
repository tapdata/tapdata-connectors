package io.tapdata.connector.iceberg.write;

import org.apache.iceberg.data.Record;

import java.util.Objects;

/**
 * Single record write envelope passed to {@link WriteStrategy}.
 *
 * <p>For V2/V3 CDC {@code DELETE}, {@code row} may be {@code null} while {@code key} is required.
 */
public final class WriteEnvelope {

    private final Op op;
    private final Record row;
    private final Record key;

    public WriteEnvelope(Op op, Record row, Record key) {
        this.op = Objects.requireNonNull(op, "op");
        this.row = row;
        this.key = key;
    }

    public static WriteEnvelope insert(Record row, Record key) {
        return new WriteEnvelope(Op.INSERT, Objects.requireNonNull(row, "row"), key);
    }

    public static WriteEnvelope update(Record row, Record key) {
        return new WriteEnvelope(Op.UPDATE, Objects.requireNonNull(row, "row"), key);
    }

    public static WriteEnvelope delete(Record row, Record key) {
        if (row == null && key == null) {
            throw new IllegalArgumentException("DELETE envelope requires either row or key");
        }
        return new WriteEnvelope(Op.DELETE, row, key);
    }

    public Op getOp() {
        return op;
    }

    public Record getRow() {
        return row;
    }

    public Record getKey() {
        return key;
    }
}
