package io.tapdata.connector.iceberg.write;

import org.apache.iceberg.io.WriteResult;

import java.io.Closeable;
import java.io.IOException;

/**
 * Per-table, per-micro-batch write strategy (Spec §4.6).
 */
public interface WriteStrategy extends Closeable {

    void write(WriteEnvelope envelope) throws IOException;

    WriteResult complete() throws IOException;

    void abort() throws IOException;

    long pendingRecords();

    long commitSeq();

    /** Returns true if writing another record would overflow any per-commit counter (e.g. V1 order low bits). */
    default boolean requiresRollBeforeNextWrite() {
        return false;
    }
}
