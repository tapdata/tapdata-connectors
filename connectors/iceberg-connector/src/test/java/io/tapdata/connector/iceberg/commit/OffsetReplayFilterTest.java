package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.entity.logger.Log;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OffsetReplayFilterTest {

    private static final class WarnCapturingLog implements Log {
        final List<String> warnings = new ArrayList<>();

        @Override
        public void debug(String message, Object... params) {}

        @Override
        public void info(String message, Object... params) {}

        @Override
        public void trace(String message, Object... params) {}

        @Override
        public void warn(String message, Object... params) {
            String rendered = message;
            if (params != null) {
                for (Object p : params) {
                    int idx = rendered.indexOf("{}");
                    if (idx >= 0) {
                        rendered = rendered.substring(0, idx) + p + rendered.substring(idx + 2);
                    }
                }
            }
            warnings.add(rendered);
        }

        @Override
        public void error(String message, Object... params) {}

        @Override
        public void error(String message, Throwable throwable) {}

        @Override
        public void fatal(String message, Object... params) {}
    }

    @Test
    void filtersCommittedAndOlderStrictIntegerOffsetsPerLane() {
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();
        store.markOffsetCommitted("lane-1", "100");
        store.markOffsetCommitted("lane-2", "50");

        OffsetReplayFilter filter = new OffsetReplayFilter(store);

        assertTrue(filter.alreadyCommitted("lane-1", "9"));
        assertTrue(filter.alreadyCommitted("lane-1", "99"));
        assertTrue(filter.alreadyCommitted("lane-1", 100L));
        assertFalse(filter.alreadyCommitted("lane-1", "101"));

        // Lane isolation
        assertTrue(filter.alreadyCommitted("lane-2", "50"));
        assertFalse(filter.alreadyCommitted("lane-2", "60"));
        assertFalse(filter.alreadyCommitted("lane-3", "1"));
    }

    @Test
    void suppressesExactMatchAndBypassesOpaqueOffsetsWithWarning() {
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();

        Map<String, String> mysqlCommitted = new LinkedHashMap<>();
        mysqlCommitted.put("file", "mysql-bin.000003");
        mysqlCommitted.put("pos", "9");
        Map<String, String> mysqlNewer = new LinkedHashMap<>();
        mysqlNewer.put("file", "mysql-bin.000003");
        mysqlNewer.put("pos", "100");
        Map<String, String> mysqlDuplicate = new LinkedHashMap<>();
        mysqlDuplicate.put("file", "mysql-bin.000003");
        mysqlDuplicate.put("pos", "9");

        store.markOffsetCommitted("mysql-lane", mysqlCommitted);

        WarnCapturingLog log = new WarnCapturingLog();
        OffsetReplayFilter filter = new OffsetReplayFilter(store, log);

        // Exact-equality duplicate of last committed opaque offset is safely filtered
        assertTrue(filter.alreadyCommitted("mysql-lane", mysqlDuplicate));
        assertEquals(0, log.warnings.size());

        // Non-equal opaque offset (pos=100 vs pos=9) MUST NOT be mis-ordered by string comparison;
        // must bypass (return false) and emit iceberg_replay_filter_bypassed warning once per lane.
        assertEquals(OptionalInt.empty(), OffsetReplayFilter.tryStrictCompare(mysqlNewer, mysqlCommitted));
        assertFalse(filter.alreadyCommitted("mysql-lane", mysqlNewer));
        assertFalse(filter.alreadyCommitted("mysql-lane", Map.of("file", "mysql-bin.000003", "pos", "200")));
        assertEquals(1, log.warnings.size(), "Bypass warning should log once per lane");
        assertTrue(log.warnings.get(0).contains("event=iceberg_replay_filter_bypassed"));
        assertTrue(log.warnings.get(0).contains("sourceLane=mysql-lane"));
        assertTrue(log.warnings.get(0).contains("reason=non_comparable_offset"));
    }

    @Test
    void respectsExplicitCustomComparatorWhenProvided() {
        CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
        store.commitUser();
        store.markOffsetCommitted("custom-lane", "v2");

        OffsetReplayFilter filter =
                new OffsetReplayFilter(
                        store,
                        (a, b) ->
                                Integer.compare(
                                        Integer.parseInt(a.toString().substring(1)),
                                        Integer.parseInt(b.toString().substring(1))));

        assertTrue(filter.alreadyCommitted("custom-lane", "v1"));
        assertTrue(filter.alreadyCommitted("custom-lane", "v2"));
        assertFalse(filter.alreadyCommitted("custom-lane", "v10"));
    }
}
