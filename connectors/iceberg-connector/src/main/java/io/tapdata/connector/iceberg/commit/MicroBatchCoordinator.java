package io.tapdata.connector.iceberg.commit;

import io.tapdata.entity.event.TapCallbackOffset;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Coordinates per-table micro-batch thresholds and per-{@code sourceLane} multi-table offset
 * barriers without performing I/O (aligned with {@code PaimonMicroBatchCoordinator}).
 *
 * <p>Guarantees that no offset callback (neither CDC DML nor Heartbeat control event) is released
 * until every table touched by that {@code sourceLane} up to that point has successfully committed.
 */
public final class MicroBatchCoordinator {

    public static final class Decision {
        private final long generation;
        private final long accumulatedRecords;
        private final boolean bySize;
        private final boolean byTime;

        public Decision(long generation, long accumulatedRecords, boolean bySize, boolean byTime) {
            this.generation = generation;
            this.accumulatedRecords = accumulatedRecords;
            this.bySize = bySize;
            this.byTime = byTime;
        }

        public long getGeneration() {
            return generation;
        }

        public long getAccumulatedRecords() {
            return accumulatedRecords;
        }

        public boolean isBySize() {
            return bySize;
        }

        public boolean isByTime() {
            return byTime;
        }

        public boolean shouldCommit() {
            return bySize || byTime;
        }
    }

    public static final class CommitTarget {
        private final TableIdentifier tableKey;
        private final long targetGeneration;
        private final long bufferedRecords;

        public CommitTarget(TableIdentifier tableKey, long targetGeneration, long bufferedRecords) {
            this.tableKey = tableKey;
            this.targetGeneration = targetGeneration;
            this.bufferedRecords = bufferedRecords;
        }

        public TableIdentifier getTableKey() {
            return tableKey;
        }

        public long getTargetGeneration() {
            return targetGeneration;
        }

        public long getBufferedRecords() {
            return bufferedRecords;
        }
    }

    public static final class CallbackReservation {
        private final String sourceLane;
        private final TapCallbackOffset payload;
        private final Map<TableIdentifier, Long> requiredTableGenerations;
        private final boolean controlEvent;
        private boolean inFlight; // guarded by the coordinator lock, only possible on a lane head

        CallbackReservation(
                String sourceLane,
                TapCallbackOffset payload,
                Map<TableIdentifier, Long> requiredTableGenerations,
                boolean controlEvent) {
            this.sourceLane = sourceLane;
            this.payload = payload;
            this.requiredTableGenerations = requiredTableGenerations;
            this.controlEvent = controlEvent;
        }

        public String getSourceLane() {
            return sourceLane;
        }

        public TapCallbackOffset getPayload() {
            return payload;
        }

        public boolean isControlEvent() {
            return controlEvent;
        }

        boolean isSatisfiedBy(Map<TableIdentifier, TableBatchState> tables) {
            for (Map.Entry<TableIdentifier, Long> req : requiredTableGenerations.entrySet()) {
                TableBatchState st = tables.get(req.getKey());
                long committed = st == null ? Long.MAX_VALUE : st.committedGeneration;
                if (committed < req.getValue()) {
                    return false;
                }
            }
            return true;
        }
    }

    private static final class TableBatchState {
        long bufferedRecordCount;
        long accumulatedRecordCount;
        long acceptedGeneration;
        long committedGeneration;
        Long commitIntervalBaseTimeMs;
        final Map<String, Long> lastAcceptedGenerationByLane = new LinkedHashMap<>();
    }

    private final Object lock = new Object();
    private final int microBatchMaxRecords;
    private final long commitIntervalMs;
    private final Map<TableIdentifier, TableBatchState> tables = new LinkedHashMap<>();
    private final Map<String, Deque<CallbackReservation>> laneQueues = new LinkedHashMap<>();

    public MicroBatchCoordinator(int microBatchMaxRecords, long commitIntervalMs) {
        if (microBatchMaxRecords <= 0) {
            throw new IllegalArgumentException("microBatchMaxRecords must be positive");
        }
        if (commitIntervalMs <= 0) {
            throw new IllegalArgumentException("commitIntervalMs must be positive");
        }
        this.microBatchMaxRecords = microBatchMaxRecords;
        this.commitIntervalMs = commitIntervalMs;
    }

    public boolean acceptInitial(TableIdentifier tableKey, int recordCount) {
        Objects.requireNonNull(tableKey, "tableKey");
        if (recordCount < 0) {
            throw new IllegalArgumentException("recordCount must be >= 0");
        }
        synchronized (lock) {
            TableBatchState state = table(tableKey);
            state.bufferedRecordCount += recordCount;
            state.accumulatedRecordCount += recordCount;
            return state.accumulatedRecordCount >= microBatchMaxRecords;
        }
    }

    public Decision acceptCdc(
            TableIdentifier tableKey, int recordCount, Set<String> sourceLanes, long nowMs) {
        Objects.requireNonNull(tableKey, "tableKey");
        if (recordCount < 0) {
            throw new IllegalArgumentException("recordCount must be >= 0");
        }
        if (recordCount == 0) {
            return new Decision(0L, 0L, false, false);
        }
        if (sourceLanes == null || sourceLanes.isEmpty()) {
            throw new IllegalArgumentException("CDC batch requires at least one sourceLane");
        }
        for (String lane : sourceLanes) {
            requireNonBlank(lane, "sourceLane");
        }

        synchronized (lock) {
            TableBatchState state = table(tableKey);
            state.bufferedRecordCount += recordCount;
            state.accumulatedRecordCount += recordCount;
            state.acceptedGeneration++;
            if (state.commitIntervalBaseTimeMs == null) {
                state.commitIntervalBaseTimeMs = nowMs;
            }
            for (String lane : sourceLanes) {
                state.lastAcceptedGenerationByLane.put(lane, state.acceptedGeneration);
            }

            boolean bySize = state.accumulatedRecordCount >= microBatchMaxRecords;
            boolean byTime = nowMs - state.commitIntervalBaseTimeMs >= commitIntervalMs;
            return new Decision(state.acceptedGeneration, state.accumulatedRecordCount, bySize, byTime);
        }
    }

    /**
     * Reserves a CDC DML offset callback on {@code sourceLane}, bound to the current uncommitted
     * generations of all tables touched by {@code sourceLane}.
     */
    public void reserveCdcOffset(String sourceLane, TapCallbackOffset offset) {
        requireNonBlank(sourceLane, "sourceLane");
        Objects.requireNonNull(offset, "offset");
        synchronized (lock) {
            Map<TableIdentifier, Long> barrier = snapshotLaneBarrierLocked(sourceLane);
            CallbackReservation reservation =
                    new CallbackReservation(sourceLane, offset, barrier, false);
            laneQueue(sourceLane).addLast(reservation);
        }
    }

    /**
     * Registers a control event (e.g., Heartbeat) on {@code sourceLane}.
     *
     * <p>If {@code sourceLane} has NO uncommitted table data AND no queued reservations ahead of it,
     * returns the reservation immediately so the caller can invoke the callback right away.
     * Otherwise queues it behind all pending table generations and returns {@code null}.
     */
    public CallbackReservation registerControl(String sourceLane, TapCallbackOffset offset) {
        requireNonBlank(sourceLane, "sourceLane");
        Objects.requireNonNull(offset, "offset");
        synchronized (lock) {
            Map<TableIdentifier, Long> barrier = snapshotLaneBarrierLocked(sourceLane);
            CallbackReservation reservation =
                    new CallbackReservation(sourceLane, offset, barrier, true);
            Deque<CallbackReservation> queue = laneQueue(sourceLane);
            queue.addLast(reservation);
            return claimHeadLocked(queue);
        }
    }

    public CommitTarget captureCommitTarget(TableIdentifier tableKey) {
        Objects.requireNonNull(tableKey, "tableKey");
        synchronized (lock) {
            TableBatchState state = table(tableKey);
            return new CommitTarget(tableKey, state.acceptedGeneration, state.bufferedRecordCount);
        }
    }

    /**
     * Marks the target committed and claims at most one ready callback per idle lane.
     * Each successful invocation must be acknowledged with {@link #callbackSucceeded}.
     */
    public List<CallbackReservation> markCommitted(CommitTarget target) {
        Objects.requireNonNull(target, "target");
        synchronized (lock) {
            TableBatchState state = table(target.getTableKey());
            if (target.getTargetGeneration() > state.committedGeneration) {
                state.committedGeneration = target.getTargetGeneration();
            }
            state.bufferedRecordCount = Math.max(0L, state.bufferedRecordCount - target.getBufferedRecords());
            state.accumulatedRecordCount = 0L;
            state.commitIntervalBaseTimeMs = null;

            return drainReadyReservationsLocked();
        }
    }

    /**
     * Releases any already-satisfied reservations (e.g. V1 replay-filtered events that produced no
     * files and have no uncommitted table generations ahead of them).
     */
    public List<CallbackReservation> drainReadyReservations() {
        synchronized (lock) {
            return drainReadyReservationsLocked();
        }
    }

    public boolean shouldCommit(TableIdentifier tableKey, long nowMs) {
        Objects.requireNonNull(tableKey, "tableKey");
        synchronized (lock) {
            TableBatchState state = tables.get(tableKey);
            if (state == null || state.bufferedRecordCount <= 0) {
                return false;
            }
            if (state.accumulatedRecordCount >= microBatchMaxRecords) {
                return true;
            }
            return state.commitIntervalBaseTimeMs != null
                    && nowMs - state.commitIntervalBaseTimeMs >= commitIntervalMs;
        }
    }

    public boolean hasBufferedRecords(TableIdentifier tableKey) {
        synchronized (lock) {
            TableBatchState state = tables.get(tableKey);
            return state != null && state.bufferedRecordCount > 0;
        }
    }

    public void clearAll() {
        synchronized (lock) {
            tables.clear();
            laneQueues.clear();
        }
    }

    public void removeTable(TableIdentifier tableKey) {
        synchronized (lock) {
            tables.remove(tableKey);
        }
    }

    private List<CallbackReservation> drainReadyReservationsLocked() {
        List<CallbackReservation> ready = new ArrayList<>();
        for (Deque<CallbackReservation> queue : laneQueues.values()) {
            CallbackReservation head = claimHeadLocked(queue);
            if (head != null) {
                ready.add(head);
            }
        }
        return ready;
    }

    private CallbackReservation claimHeadLocked(Deque<CallbackReservation> queue) {
        CallbackReservation head = queue.peekFirst();
        if (head == null || head.inFlight || !head.isSatisfiedBy(tables)) {
            return null;
        }
        head.inFlight = true;
        return head;
    }

    /** Keep the lane blocked until the engine accepts its offset, then hand off the next head. */
    public CallbackReservation callbackSucceeded(CallbackReservation completed) {
        synchronized (lock) {
            Deque<CallbackReservation> queue = laneQueues.get(completed.sourceLane);
            if (queue == null || queue.peekFirst() != completed || !completed.inFlight) {
                throw new IllegalStateException("Unexpected callback for lane " + completed.sourceLane);
            }
            queue.removeFirst();
            if (queue.isEmpty()) {
                laneQueues.remove(completed.sourceLane);
                return null;
            }
            return claimHeadLocked(queue);
        }
    }

    private Map<TableIdentifier, Long> snapshotLaneBarrierLocked(String sourceLane) {
        Map<TableIdentifier, Long> barrier = new LinkedHashMap<>();
        for (Map.Entry<TableIdentifier, TableBatchState> entry : tables.entrySet()) {
            Long gen = entry.getValue().lastAcceptedGenerationByLane.get(sourceLane);
            if (gen != null && gen > entry.getValue().committedGeneration) {
                barrier.put(entry.getKey(), gen);
            }
        }
        return barrier.isEmpty() ? Collections.emptyMap() : barrier;
    }

    private TableBatchState table(TableIdentifier tableKey) {
        return tables.computeIfAbsent(tableKey, k -> new TableBatchState());
    }

    private Deque<CallbackReservation> laneQueue(String sourceLane) {
        return laneQueues.computeIfAbsent(sourceLane, k -> new ArrayDeque<>());
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
