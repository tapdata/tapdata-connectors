package io.tapdata.connector.paimon.metrics;

final class AlertCooldownState {
    boolean emittedOnce;
    long lastEmittedAtNanos, suppressedCount;
    long generation;
    AlertConditionState condition = new AlertConditionState();
}
