package io.tapdata.connector.paimon.metrics;

public enum FailureStage {
    WRITE,
    PREPARE,
    COMMIT,
    CONFIRM,
    STATE_SAVE,
    OFFSET_CALLBACK,
    DDL,
    STOP_CONTROL
}
