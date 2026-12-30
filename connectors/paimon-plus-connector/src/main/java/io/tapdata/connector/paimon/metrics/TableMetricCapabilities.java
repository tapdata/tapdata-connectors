package io.tapdata.connector.paimon.metrics;

import org.apache.paimon.table.BucketMode;

import java.util.Objects;

public final class TableMetricCapabilities {
    public final BucketMode bucketMode;
    public final boolean primaryKeyTable;
    public final boolean writeOnly;
    public final boolean onlineCompaction;
    public final boolean level0Supported;
    public final int compactionTrigger;

    public TableMetricCapabilities(BucketMode mode, boolean pk, boolean writeOnly, int trigger) {
        bucketMode = Objects.requireNonNull(mode);
        primaryKeyTable = pk;
        this.writeOnly = writeOnly;
        onlineCompaction =
                !writeOnly
                        && (pk ? mode != BucketMode.POSTPONE_MODE : mode == BucketMode.HASH_FIXED);
        level0Supported = onlineCompaction && pk;
        if (trigger < 1) throw new IllegalArgumentException("Invalid compaction trigger");
        compactionTrigger = trigger;
    }
}
