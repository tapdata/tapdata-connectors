package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.Schema;
import org.apache.iceberg.io.WriteResult;

import java.io.IOException;
import java.util.Objects;
import java.util.Set;

/**
 * Equality-delete upsert strategy for V2/V3 tables in CDC stage (Spec §4.6.2).
 */
public final class EqualityDeltaStrategy implements WriteStrategy {

    private final long commitSeq;
    private final RecordDeltaTaskWriter writer;
    private long pendingRecords = 0L;

    public EqualityDeltaStrategy(
            TableHandle tableHandle,
            String commitUser,
            long commitSeq,
            Set<Integer> primaryKeyFieldIds,
            IcebergWriteOptions options) {
        this.commitSeq = commitSeq;
        this.writer =
                RecordDeltaTaskWriter.create(
                        tableHandle, commitUser, commitSeq, primaryKeyFieldIds, options);
    }

    public Schema deleteSchema() {
        return writer.deleteSchema();
    }

    @Override
    public void write(WriteEnvelope envelope) throws IOException {
        Objects.requireNonNull(envelope, "envelope");
        switch (envelope.getOp()) {
            case INSERT:
            case UPDATE:
                writer.upsert(envelope.getKey(), envelope.getRow());
                break;
            case DELETE:
                writer.deleteKey(envelope.getKey());
                break;
            default:
                throw new IllegalArgumentException("Unsupported op: " + envelope.getOp());
        }
        pendingRecords++;
    }

    @Override
    public WriteResult complete() throws IOException {
        return writer.complete();
    }

    @Override
    public void abort() throws IOException {
        writer.abort();
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }

    @Override
    public long pendingRecords() {
        return pendingRecords;
    }

    @Override
    public long commitSeq() {
        return commitSeq;
    }
}
