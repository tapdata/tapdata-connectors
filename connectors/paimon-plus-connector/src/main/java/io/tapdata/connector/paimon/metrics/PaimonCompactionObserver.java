package io.tapdata.connector.paimon.metrics;

/**
 * Pure read-only observer for PaimonCompactionExecutor. Must never throw, block, or acquire Level
 * 0-2 locks. Uses ZERO shared ConcurrentHashMap: waiting tasks are represented by direct
 * ActiveCompactionTask handles (AtomicInteger state: WAITING -> RUNNING -> FINALIZED) + AtomicLong
 * waitingTasks, and the single running task on the 1-thread PaimonCompactionExecutor is held in
 * AtomicReference<ActiveCompactionTask> runningTask. Strictly separates Layer 1 lock-free mandatory
 * task bookkeeping (NEVER skipped after terminal freeze) from Layer 2 freeze-gated stats accounting
 * & event publishing (R4-P1-06 / R6-P0-01 / R7-P0-01).
 */
public interface PaimonCompactionObserver {

    PaimonCompactionObserver NOOP = new PaimonCompactionObserver() {};

    /**
     * Invoked inside controlLock BEFORE delegate.execute(future): Layer 1 strictly lock-free
     * allocation of direct ActiveCompactionTask(WAITING) handle + AtomicLong waitingTasks increment
     * (and lock-free unpark of metricsControlThread if 0->1). NEVER touches any shared
     * ConcurrentHashMap or Level 3/4 lock.
     */
    default Object onSubmitted(long taskId, long submittedAtNanos) {
        return null;
    }

    /**
     * Invoked inside controlLock when delegate.execute fails before task acceptance: Layer 1
     * strictly lock-free direct-handle CAS(WAITING -> FINALIZED) + waitingTasks.decrementAndGet()
     * ONLY (zero CHM).
     */
    default void onSubmissionRolledBack(long taskId, Object taskHandle) {}

    /**
     * Invoked on Compaction worker thread immediately before CompactTask.call(): writes
     * handle.startedAtNanos BEFORE handle.state.compareAndSet(WAITING, RUNNING) (JLS §17.4.5 safe
     * publication), transitions waitingTasks-- / runningTasks++, publishes runningTask.set(handle),
     * and unparks metricsControlThread for 30s in-progress scheduling.
     */
    default void onStarted(long taskId, Object taskHandle, long startedAtNanos) {}

    /** The task succeeded, but file counts and sizes could not be captured. */
    default void onCaptureFailed(Object taskHandle) {}

    /**
     * Invoked at most once per taskId strictly OUTSIDE controlLock: on run() finally exit, or after
     * releasing controlLock for tasks drained by cancelForStop (CANCELLED_BEFORE_START, potentially
     * running on the STOP supervisor thread). For CANCELLED_BEFORE_START, executes ONLY lock-free
     * CAS(WAITING -> FINALIZED) on taskHandle + waitingTasks.decrementAndGet() (zero shared Map,
     * zero lifecycleRwLock, zero Level 3/4 locks — R6/R7-P0-01). For all other worker-thread
     * outcomes, executes handle.state.getAndSet(FINALIZED), clears
     * runningTask.compareAndSet(handle, null), decrements runningTasks/waitingTasks & closes
     * SlidingBusyWindow unconditionally (even post-freeze), then runs Layer 2 stats/event emission
     * under lifecycleRwLock.readLock().
     */
    default void onTerminal(
            long taskId,
            Object taskHandle,
            CompactionOutcome outcome,
            long finishedAtNanos,
            long durationMs,
            int beforeFiles,
            int afterFiles,
            long beforeBytes,
            long afterBytes,
            String errorType,
            String errorSummary) {}
}
