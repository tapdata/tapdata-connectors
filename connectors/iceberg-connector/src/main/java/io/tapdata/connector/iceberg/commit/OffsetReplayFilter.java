package io.tapdata.connector.iceberg.commit;

import io.tapdata.entity.logger.Log;

import java.math.BigInteger;
import java.util.Comparator;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Best-effort replay filter for format-version-1 CDC tables (Spec FR-016, O-2 closed 2026-12-13).
 *
 * <p>Because Tapdata Engine forwards heterogeneous, non-{@link Comparable} source offset objects
 * ({@code MysqlStreamOffset}, {@code PostgresOffset}, {@code MongoV4StreamOffset}, etc.), V1 CDC
 * provides <b>At-Least-Once</b> delivery:
 * <ul>
 *   <li>Exact-equality replay of the last committed offset is suppressed.</li>
 *   <li>Strict integer scalar offsets (matching {@code ^-?\d+$}) are compared numerically via
 *       {@link BigInteger}.</li>
 *   <li>All other opaque/non-comparable offsets emit a structured warning
 *       ({@code event=iceberg_replay_filter_bypassed}) and pass through ({@code false}) so newer
 *       events are never falsely dropped by lexicographic mis-ordering.</li>
 * </ul>
 */
public class OffsetReplayFilter {

    private static final Pattern STRICT_INTEGER = Pattern.compile("^-?\\d+$");

    private final CommitStateStore stateStore;
    private final Comparator<Object> customComparator;
    private final Log log;
    private final Set<String> warnedLanes = ConcurrentHashMap.newKeySet();

    public OffsetReplayFilter(CommitStateStore stateStore) {
        this(stateStore, null, null);
    }

    public OffsetReplayFilter(CommitStateStore stateStore, Log log) {
        this(stateStore, null, log);
    }

    public OffsetReplayFilter(CommitStateStore stateStore, Comparator<Object> customComparator) {
        this(stateStore, customComparator, null);
    }

    public OffsetReplayFilter(
            CommitStateStore stateStore, Comparator<Object> customComparator, Log log) {
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore");
        this.customComparator = customComparator;
        this.log = log;
    }

    /**
     * Returns {@code true} only when {@code offset} on {@code sourceLane} can be proven to be
     * already committed (exact match, strict integer {@code <=}, or custom comparator {@code <=}).
     * Non-comparable opaque offsets log {@code iceberg_replay_filter_bypassed} and return
     * {@code false} (At-Least-Once pass-through).
     */
    public boolean alreadyCommitted(String sourceLane, Object offset) {
        if (sourceLane == null || offset == null) {
            return false;
        }
        Object committed = stateStore.committedOffset(sourceLane);
        if (committed == null) {
            return false;
        }
        if (customComparator != null) {
            return customComparator.compare(offset, committed) <= 0;
        }
        OptionalInt cmp = tryStrictCompare(offset, committed);
        if (cmp.isPresent()) {
            return cmp.getAsInt() <= 0;
        }
        if (warnedLanes.add(sourceLane) && log != null) {
            log.warn(
                    "event=iceberg_replay_filter_bypassed sourceLane={} reason=non_comparable_offset",
                    sourceLane);
        }
        return false;
    }

    /**
     * Safely compares two offsets ONLY when they are exact string equals or both strict integer
     * scalars. Never falls back to lexicographic string comparison (which mis-orders e.g. MySQL
     * binlog {@code pos=100} before {@code pos=9}).
     */
    public static OptionalInt tryStrictCompare(Object candidate, Object committed) {
        if (candidate == null || committed == null) {
            return OptionalInt.empty();
        }
        String a = candidate.toString().trim();
        String b = committed.toString().trim();
        if (a.equals(b)) {
            return OptionalInt.of(0);
        }
        if (STRICT_INTEGER.matcher(a).matches() && STRICT_INTEGER.matcher(b).matches()) {
            return OptionalInt.of(new BigInteger(a).compareTo(new BigInteger(b)));
        }
        return OptionalInt.empty();
    }
}
