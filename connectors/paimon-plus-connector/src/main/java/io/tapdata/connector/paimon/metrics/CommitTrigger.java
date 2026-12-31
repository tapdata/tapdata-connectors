package io.tapdata.connector.paimon.metrics;

public enum CommitTrigger {
    SIZE,
    TIME,
    SCHEDULER,
    INITIAL,
    DDL,
    STOP,
    PENDING_RETRY,
    FINAL_COMPACTION
}
