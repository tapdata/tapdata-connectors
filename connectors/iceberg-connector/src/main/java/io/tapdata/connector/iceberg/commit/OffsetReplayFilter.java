package io.tapdata.connector.iceberg.commit;

import java.math.BigInteger;
import java.util.Comparator;
import java.util.Objects;

/**
 * Filters replayed CDC events on format-version-1 tables so append-only writes do not duplicate rows
 * after crash/restart when an offset was committed to Iceberg before {@code flushOffsetCallback}
 * completed (FR-016, Spec §4.10 & §9.4).
 *
 * <p>Uses a pluggable {@link Comparator} (defaulting to numeric-or-lexicographic string comparison,
 * pending T051 live-engine verification for complex source offset payloads).
 */
public class OffsetReplayFilter {

    private final CommitStateStore stateStore;
    private final Comparator<Object> offsetComparator;

    public OffsetReplayFilter(CommitStateStore stateStore) {
        this(stateStore, OffsetReplayFilter::defaultCompare);
    }

    public OffsetReplayFilter(CommitStateStore stateStore, Comparator<Object> offsetComparator) {
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore");
        this.offsetComparator = Objects.requireNonNull(offsetComparator, "offsetComparator");
    }

    /**
     * Returns {@code true} if {@code offset} on {@code sourceLane} is less than or equal to the
     * last committed offset recorded in {@link CommitStateStore}.
     */
    public boolean alreadyCommitted(String sourceLane, Object offset) {
        if (sourceLane == null || offset == null) {
            return false;
        }
        Object committed = stateStore.committedOffset(sourceLane);
        if (committed == null) {
            return false;
        }
        return offsetComparator.compare(offset, committed) <= 0;
    }

    public static int defaultCompare(Object candidate, Object committed) {
        String a = candidate.toString().trim();
        String b = committed.toString().trim();
        try {
            BigInteger biA = new BigInteger(a);
            BigInteger biB = new BigInteger(b);
            return biA.compareTo(biB);
        } catch (NumberFormatException ignored) {
            return a.compareTo(b);
        }
    }
}
