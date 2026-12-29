package io.tapdata.connector.paimon.write.bucket;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.service.PaimonStopResources;

import org.apache.paimon.disk.IOManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableWrite;

import java.util.Objects;

/** Immutable construction context shared by all bucket writer strategies. */
public final class PaimonBucketWriterStrategyContext {

    private final PaimonStopResources.Scope stopScope;
    PaimonStopResources.Scope stopScope() { return stopScope; }
    private final String tableKey;
    private final FileStoreTable table;
    private final StreamTableWrite writer;
    private final String commitUser;
    private final IOManager ioManager;
    private final PaimonWriteSemanticContract writeSemanticContract;
    private final boolean countEmittedRows;

    public PaimonBucketWriterStrategyContext(
            String tableKey,
            FileStoreTable table,
            StreamTableWrite writer,
            String commitUser,
            IOManager ioManager,
            PaimonWriteSemanticContract writeSemanticContract) {
        this(tableKey, table, writer, commitUser, ioManager, writeSemanticContract,
                PaimonStopResources.Scope.standalone("bucket strategy " + tableKey));
    }

    public PaimonBucketWriterStrategyContext(
            String tableKey,
            FileStoreTable table,
            StreamTableWrite writer,
            String commitUser,
            IOManager ioManager,
            PaimonWriteSemanticContract writeSemanticContract, PaimonStopResources.Scope stopScope) {
        this(tableKey, table, writer, commitUser, ioManager, writeSemanticContract, stopScope, true);
    }

    public PaimonBucketWriterStrategyContext(
            String tableKey,
            FileStoreTable table,
            StreamTableWrite writer,
            String commitUser,
            IOManager ioManager,
            PaimonWriteSemanticContract writeSemanticContract,
            PaimonStopResources.Scope stopScope,
            boolean countEmittedRows) {
        this.countEmittedRows = countEmittedRows;
        this.stopScope = Objects.requireNonNull(stopScope);
        this.tableKey = Objects.requireNonNull(tableKey, "tableKey");
        this.table = Objects.requireNonNull(table, "table");
        this.writer = Objects.requireNonNull(writer, "writer");
        this.commitUser = Objects.requireNonNull(commitUser, "commitUser");
        this.ioManager = ioManager;
        this.writeSemanticContract =
                Objects.requireNonNull(writeSemanticContract, "writeSemanticContract");
    }

    boolean countEmittedRows() {
        return countEmittedRows;
    }

    String tableKey() {
        return tableKey;
    }

    FileStoreTable table() {
        return table;
    }

    StreamTableWrite writer() {
        return writer;
    }

    String commitUser() {
        return commitUser;
    }

    IOManager ioManager() {
        return ioManager;
    }

    PaimonWriteSemanticContract writeSemanticContract() {
        return writeSemanticContract;
    }
}
