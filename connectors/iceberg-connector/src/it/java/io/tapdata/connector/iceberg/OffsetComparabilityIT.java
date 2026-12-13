package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.OffsetReplayFilter;
import io.tapdata.entity.event.TapCallbackOffset;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T051 (Spec O-2 Precondition 1): Verifies {@link TapCallbackOffset#KEY_STREAM_OFFSET} ordering
 * behavior across scalar numeric offsets and heterogeneous Tapdata source connector offsets
 * ({@code MysqlStreamOffset}, {@code PostgresOffset}, {@code MongoV4StreamOffset}).
 *
 * <p>Per the closed O-2 decision (T054, FR-016):
 * <ul>
 *   <li>Strict integer scalar offsets and exact-equality duplicates are filtered.</li>
 *   <li>Opaque non-comparable source offsets return {@link OptionalInt#empty()} from
 *       {@link OffsetReplayFilter#tryStrictCompare} and bypass filtering (At-Least-Once) so newer
 *       events (e.g. MySQL {@code pos=100} after {@code pos=9}) are never falsely dropped.</li>
 * </ul>
 */
public class OffsetComparabilityIT {

    @Test
    void provesScalarNumericOffsetsAreComparableAndFiltered() {
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();
        OffsetReplayFilter filter = new OffsetReplayFilter(store);

        TapCallbackOffset older = new TapCallbackOffset().streamOffset(9L);
        TapCallbackOffset newer = new TapCallbackOffset().streamOffset(100L);

        store.markOffsetCommitted("scalar-lane", older.get(TapCallbackOffset.KEY_STREAM_OFFSET));
        assertTrue(filter.alreadyCommitted("scalar-lane", older.get(TapCallbackOffset.KEY_STREAM_OFFSET)));
        assertFalse(filter.alreadyCommitted("scalar-lane", newer.get(TapCallbackOffset.KEY_STREAM_OFFSET)));
    }

    @Test
    void provesHeterogeneousTapdataSourceOffsetsSafelyBypassFiltering() {
        // Real MySQL Debezium offset shape (MysqlStreamOffset.offset Map<String, String>):
        // pos=9 vs pos=100 in the same binlog file — generic string ordering puts "pos=100" < "pos=9".
        Map<String, String> mysqlOlder = new LinkedHashMap<>();
        mysqlOlder.put("file", "mysql-bin.000003");
        mysqlOlder.put("pos", "9");
        Map<String, String> mysqlNewer = new LinkedHashMap<>();
        mysqlNewer.put("file", "mysql-bin.000003");
        mysqlNewer.put("pos", "100");

        assertFalse(mysqlOlder instanceof Comparable<?>, "Map-based MysqlStreamOffset is not Comparable");
        assertTrue(
                mysqlNewer.toString().compareTo(mysqlOlder.toString()) < 0,
                "Raw string comparison would mis-order newer MySQL binlog pos=100 before pos=9");
        assertEquals(
                OptionalInt.empty(),
                OffsetReplayFilter.tryStrictCompare(mysqlNewer, mysqlOlder),
                "tryStrictCompare must refuse lexicographic ordering on opaque offsets");

        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();
        store.markOffsetCommitted("mysql-lane", mysqlOlder);
        OffsetReplayFilter filter = new OffsetReplayFilter(store);

        // Exact duplicate suppressed; newer pos=100 safely passes through (At-Least-Once)
        assertTrue(filter.alreadyCommitted("mysql-lane", mysqlOlder));
        assertFalse(filter.alreadyCommitted("mysql-lane", mysqlNewer));

        // Real MongoDB change stream resume token shape (MongoV4StreamOffset.resumeToken)
        Map<String, String> mongoTokenA = Map.of("_data", "8265A1B2C3000000012B022C0100296E5A1004");
        Map<String, String> mongoTokenB = Map.of("_data", "8265A1B2C3000000022B022C0100296E5A1004");
        assertFalse(mongoTokenA instanceof Comparable<?>);
        assertEquals(OptionalInt.empty(), OffsetReplayFilter.tryStrictCompare(mongoTokenB, mongoTokenA));

        // Optional live capture check if ICEBERG_IT_LIVE_OFFSETS is supplied
        String captured = System.getenv("ICEBERG_IT_LIVE_OFFSETS");
        if (captured != null && !captured.trim().isEmpty()) {
            String[] orderedOffsets = captured.split(",");
            CommitStateStore liveStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
            liveStore.commitUser();
            OffsetReplayFilter liveFilter = new OffsetReplayFilter(liveStore);
            for (int i = 0; i < orderedOffsets.length - 1; i++) {
                String older = orderedOffsets[i].trim();
                String newer = orderedOffsets[i + 1].trim();
                liveStore.markOffsetCommitted("live-lane", older);
                assertTrue(liveFilter.alreadyCommitted("live-lane", older));
                assertFalse(liveFilter.alreadyCommitted("live-lane", newer));
            }
        }
    }
}
