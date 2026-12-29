package io.tapdata.connector.paimon.metrics;

public enum CompactionDiscardReason {
    BUDGET_EXHAUSTED,
    STOP_CANCELLED,
    NATIVE_FAILURE
}
