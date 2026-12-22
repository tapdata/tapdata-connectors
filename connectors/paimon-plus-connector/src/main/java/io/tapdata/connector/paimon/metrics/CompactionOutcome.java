package io.tapdata.connector.paimon.metrics;

public enum CompactionOutcome {
    COMPLETED,
    NATIVE_TASK_FAILURE,
    STOP_AUTHORIZED_CANCELLATION,
    CANCELLED_BEFORE_START,
    CONTROL_FAILURE,
    FINAL_BUDGET_EXHAUSTED
}
