package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.OffsetReplayFilter;
import io.tapdata.entity.event.TapCallbackOffset;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T051 (Spec O-2): Verifies that {@link TapCallbackOffset} stream offsets emitted by a live
 * Tapdata Engine within a single {@code sourceLane} can be strictly ordered for V1 replay filtering.
 *
 * <p>Run against a live Tapdata Engine capture by setting {@code ICEBERG_IT_LIVE_OFFSETS}
 * (comma-separated chronological offset strings captured from the target engine).
 */
public class OffsetComparabilityIT {

    @Test
    void verifiesCapturedLiveEngineOffsetsAreMonotonicallyComparable() {
        String captured = System.getenv("ICEBERG_IT_LIVE_OFFSETS");
        Assumptions.assumeTrue(
                captured != null && !captured.trim().isEmpty(),
                "Skipping live-engine O-2 offset comparability IT: set ICEBERG_IT_LIVE_OFFSETS");

        String[] orderedOffsets = captured.split(",");
        Assumptions.assumeTrue(orderedOffsets.length >= 2, "Need at least 2 captured offsets");

        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();
        OffsetReplayFilter filter = new OffsetReplayFilter(store);

        for (int i = 0; i < orderedOffsets.length - 1; i++) {
            String older = orderedOffsets[i].trim();
            String newer = orderedOffsets[i + 1].trim();
            TapCallbackOffset cbOlder = new TapCallbackOffset().streamOffset(older);
            TapCallbackOffset cbNewer = new TapCallbackOffset().streamOffset(newer);

            store.markOffsetCommitted("live-lane", cbOlder.get(TapCallbackOffset.KEY_STREAM_OFFSET));
            assertTrue(
                    filter.alreadyCommitted("live-lane", cbOlder.get(TapCallbackOffset.KEY_STREAM_OFFSET)),
                    "Committed offset must be filtered: " + older);
            assertFalse(
                    filter.alreadyCommitted("live-lane", cbNewer.get(TapCallbackOffset.KEY_STREAM_OFFSET)),
                    "Newer offset must NOT be filtered: older=" + older + ", newer=" + newer);
        }
    }
}
