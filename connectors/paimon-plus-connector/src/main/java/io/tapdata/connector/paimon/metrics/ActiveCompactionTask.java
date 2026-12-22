package io.tapdata.connector.paimon.metrics;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** A waiting handle is reachable directly from its future, never indexed by task ID. */
final class ActiveCompactionTask {
    static final int WAITING = 0;
    static final int RUNNING = 1;
    static final int FINALIZED = 2;

    final long taskId;
    final long submittedAtNanos;
    final AtomicInteger state = new AtomicInteger(WAITING);
    long startedAtNanos; // published by the transition to RUNNING
    boolean filesValid = true; // worker-confined through the terminal callback
    final AtomicBoolean slowAlertEmitted = new AtomicBoolean();
    // Only the control thread advances the in-progress clock.
    boolean inProgressLogged;
    long lastInProgressLogNanos;

    ActiveCompactionTask(long id, long submitted) {
        taskId = id;
        submittedAtNanos = submitted;
    }
}
