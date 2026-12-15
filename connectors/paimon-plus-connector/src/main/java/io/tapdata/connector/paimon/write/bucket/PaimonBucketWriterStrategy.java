package io.tapdata.connector.paimon.write.bucket;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.sink.CommitMessage;

import java.util.List;

/**
 * Connector-internal write contract for one Paimon bucket mode.
 *
 * <p>The interface intentionally excludes Paimon's explicit-bucket and direct-compaction APIs so
 * callers cannot bypass the connector commit state machine. Paimon 1.3.1 likewise selects a
 * distinct write topology for every {@link BucketMode}:
 * https://github.com/apache/paimon/blob/release-1.3.1/paimon-flink/paimon-flink-common/src/main/java/org/apache/paimon/flink/sink/FlinkSinkBuilder.java
 */
public interface PaimonBucketWriterStrategy extends AutoCloseable {

    BucketMode bucketMode();

    /** Immutable target-table semantics resolved before allocating this strategy's resources. */
    PaimonWriteSemanticContract writeSemanticContract();

    /** Validate non-null target-row fields required by this bucket strategy. */
    void validateRoutingRow(InternalRow row, String operation);

    void write(InternalRow row) throws Exception;

    /** Runs mode-specific prepare work and raw writer prepare with the same identifier. */
    List<CommitMessage> prepareCommit(long commitIdentifier) throws Exception;

    /** 停止专用准备：保留模式钩子，并等待原生 Compaction 结果。 */
    List<CommitMessage> prepareFinalCommit(long commitIdentifier) throws Exception;

    /** True when the rows of a commit are only readable once a compaction result has been committed. */
    boolean requiresCompactionForCommit();

    /** True once Paimon published the COMPACT snapshot of the given commit identifier. */
    boolean compactionResultPublished(long commitIdentifier) throws Exception;

    @Override
    void close() throws Exception;
}
