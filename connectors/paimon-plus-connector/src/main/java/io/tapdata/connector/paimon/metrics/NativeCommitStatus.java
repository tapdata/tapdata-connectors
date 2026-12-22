package io.tapdata.connector.paimon.metrics;

public enum NativeCommitStatus {
    DIRECT_CONFIRMED,
    FILTER_RECOMMITTED,
    FILTER_ALREADY_COMMITTED,
    UNKNOWN_OR_FAILED
}
