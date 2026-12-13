package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.OffsetReplayFilter;
import io.tapdata.entity.event.TapCallbackOffset;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T051 (Spec O-2 Precondition 1): Verifies whether {@link TapCallbackOffset#KEY_STREAM_OFFSET}
 * values emitted by Tapdata Engine within a single {@code sourceLane} have a universal total order
 * suitable for V1 replay filtering.
 *
 * <p>Source-verified against Tapdata Engine ({@code HazelcastTargetPdkBaseNode.java:1555-1566}) and
 * Tapdata source connectors ({@code MysqlStreamOffset}, {@code PostgresOffset},
 * {@code MongoV4StreamOffset}, {@code ShareCDCOffset}):
 * <ul>
 *   <li>Tapdata Engine forwards the source connector's raw {@code Object streamOffset} untouched
 *       with no {@link Comparable} contract or monotonic engine sequence number.</li>
 *   <li>Pure scalar numeric offsets (e.g. single-partition sequence numbers) are ordered properly
 *       by {@link OffsetReplayFilter#defaultCompare}.</li>
 *   <li>Real heterogeneous source offsets such as MySQL binlog maps ({@code file + pos + gtids}),
 *       MongoDB opaque BSON resume tokens, and multi-shard maps do NOT implement {@link Comparable}
 *       and break generic string/numeric comparison (e.g. {@code pos=9} sorts after {@code pos=100}
 *       lexicographically, risking silent data loss if filtered!).</li>
 * </ul>
 *
 * <p>Optionally, if {@code ICEBERG_IT_LIVE_OFFSETS} is provided (comma-separated chronological
 * offsets captured from a live engine run), those captured offsets are also verified.
 */
public class OffsetComparabilityIT {

    @Test
    void provesScalarNumericOffsetsAreComparable() {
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
    void provesHeterogeneousTapdataSourceOffsetsLackUniversalTotalOrder() {
        // Real MySQL Debezium offset shape (MysqlStreamOffset.offset Map<String, String>):
        // pos=9 vs pos=100 in the same binlog file — string comparison puts "pos=100" < "pos=9"!
        Map<String, String> mysqlOlder = new LinkedHashMap<>();
        mysqlOlder.put("file", "mysql-bin.000003");
        mysqlOlder.put("pos", "9");
        Map<String, String> mysqlNewer = new LinkedHashMap<>();
        mysqlNewer.put("file", "mysql-bin.000003");
        mysqlNewer.put("pos", "100");

        assertFalse(mysqlOlder instanceof Comparable<?>, "Map-based MysqlStreamOffset is not Comparable");
        // Demonstrate the exact hazard if generic lexicographic comparison is used blindly:
        // "pos=100" compares LESS than "pos=9", which would falsely discard a NEWER event!
        assertTrue(
                OffsetReplayFilter.defaultCompare(mysqlNewer, mysqlOlder) < 0,
                "Generic string comparison mis-orders newer MySQL binlog pos=100 before pos=9");

        // Real MongoDB change stream resume token shape (MongoV4StreamOffset.resumeToken):
        // Opaque hex token with no guaranteed total order across cluster topology/format versions.
        Map<String, String> mongoTokenA = Map.of("_data", "8265A1B2C3000000012B022C0100296E5A1004");
        assertFalse(mongoTokenA instanceof Comparable<?>, "MongoDB resumeToken payload is not Comparable");

        // Optional live capture check if ICEBERG_IT_LIVE_OFFSETS is supplied
        String captured = System.getenv("ICEBERG_IT_LIVE_OFFSETS");
        if (captured != null && !captured.trim().isEmpty()) {
            String[] orderedOffsets = captured.split(",");
            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            store.commitUser();
            OffsetReplayFilter filter = new OffsetReplayFilter(store);
            for (int i = 0; i < orderedOffsets.length - 1; i++) {
                String older = orderedOffsets[i].trim();
                String newer = orderedOffsets[i + 1].trim();
                store.markOffsetCommitted("live-lane", older);
                assertTrue(filter.alreadyCommitted("live-lane", older));
                assertFalse(filter.alreadyCommitted("live-lane", newer));
            }
        }
    }
}
