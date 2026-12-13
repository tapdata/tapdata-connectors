package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;

import java.util.Set;

/**
 * Selects {@link WriteStrategy} based on target table format version and {@link SyncStage}.
 */
public final class WriteStrategyFactory {

    private WriteStrategyFactory() {}

    public static WriteStrategy create(
            TableHandle tableHandle,
            SyncStage stage,
            String commitUser,
            long commitSeq,
            Set<Integer> primaryKeyFieldIds,
            IcebergWriteOptions options) {
        if (tableHandle.formatVersion() == 1 || stage == SyncStage.INITIAL_SYNC) {
            return new AppendOnlyStrategy(tableHandle, commitUser, commitSeq, options);
        }
        throw new UnsupportedOperationException(
                "EqualityDeltaStrategy for V2/V3 CDC is implemented in Phase 4 (T031-T032)");
    }
}
