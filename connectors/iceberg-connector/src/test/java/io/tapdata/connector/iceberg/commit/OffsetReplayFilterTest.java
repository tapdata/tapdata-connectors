package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.TestFixtures;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OffsetReplayFilterTest {

    @Test
    void filtersCommittedAndOlderOffsetsPerLane() {
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();
        store.markOffsetCommitted("lane-1", "100");
        store.markOffsetCommitted("lane-2", "50");

        OffsetReplayFilter filter = new OffsetReplayFilter(store);

        assertTrue(filter.alreadyCommitted("lane-1", "99"));
        assertTrue(filter.alreadyCommitted("lane-1", "100"));
        assertFalse(filter.alreadyCommitted("lane-1", "101"));

        // Lane isolation
        assertTrue(filter.alreadyCommitted("lane-2", "50"));
        assertFalse(filter.alreadyCommitted("lane-2", "60"));
        assertFalse(filter.alreadyCommitted("lane-3", "1"));
    }
}
