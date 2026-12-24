package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.entity.event.dml.*;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.sql.SQLException;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DorisBatchPlannerTest {
    private static final String DDL = "CREATE TABLE `t` (\n  `id` bigint NOT NULL,\n  `a` string,\n  `b` string\n"
            + ") ENGINE=OLAP\nUNIQUE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1\n"
            + "PROPERTIES (\n\"enable_unique_key_merge_on_write\" = \"true\"\n);";
    private final DorisJdbcContext jdbc = mock(DorisJdbcContext.class);
    private final DorisConfig config = new DorisConfig();
    private final DorisBatchPlanner planner = new DorisBatchPlanner(jdbc);
    private final TapTable table = new TapTable("t", "t").add(new TapField("id", "bigint").primaryKeyPos(1))
            .add(new TapField("a", "string")).add(new TapField("b", "string"));
    private final DorisWriteStats.Call stats = new DorisWriteStats.Call();

    @BeforeEach
    void setup() throws Exception {
        when(jdbc.getConfig()).thenReturn(config);
        when(jdbc.showCreateTable("t")).thenReturn(DDL);
    }

    private TapUpdateRecordEvent row(Object id, String col) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", id);
        after.put(col, null);
        return new TapUpdateRecordEvent().init().before(Collections.singletonMap("id", id)).after(after);
    }

    private List<TapRecordEvent> alternating() {
        return Collections.unmodifiableList(Arrays.asList(row(1, "b"), row(2L, "a"), row(3, "b"), row(4, "a")));
    }

    @Test
    void crossCallKeysMustBeStableIntegers() {
        assertEquals(Long.valueOf(7), DorisBatchPlanner.singleKey(table, row(7, "a")));
        assertNull(DorisBatchPlanner.singleKey(table, row("07", "a")));
        assertNull(DorisBatchPlanner.singleKey(table, row(7L, "a").before(Collections.singletonMap("id", 8))));
        assertNull(DorisBatchPlanner.singleKey(table, row(7L, "a").before(null)));
        assertNull(DorisBatchPlanner.singleKey(new TapTable("t", "t").add(
                new TapField("id", "string").primaryKeyPos(1)), row(7L, "a")));
    }

    private DorisBatch jsonRow(char value) {
        JsonSerializer json = new JsonSerializer();
        DorisBatch batch = new DorisBatch(5, json);
        batch.write(json.batchStart());
        batch.addRow(new byte[]{(byte) value});
        return batch;
    }

    @Test
    void acceptsOnlyCompatibleDistinctKeysWithinJsonBudget() throws Exception {
        Set<String> a = Collections.singleton("a");
        DorisBatch first = jsonRow('1');
        DorisWriteCoordinator.Group group = new DorisWriteCoordinator.Group(first, a, 1, true);
        assertFalse(group.add(a, 1, jsonRow('1')));
        assertFalse(group.add(Collections.singleton("b"), 2, jsonRow('2')));
        group.open = false;
        assertFalse(group.add(a, 2, jsonRow('2')));
        group.open = true;
        DorisBatch next = jsonRow('2');
        assertTrue(group.add(a, 2, next));
        next.clear();
        assertFalse(group.add(a, 3, jsonRow('3')));
        first.finish();
        assertEquals(2, first.rows());
        assertEquals(5, first.getContentLength());
        ReplayableStreamLoadEntity entity = new ReplayableStreamLoadEntity(first, new StreamLoadDiagnostics());
        assertEquals("[1,2]", org.apache.http.util.EntityUtils.toString(entity));
    }

    @Test
    void groupsInFirstSeenOrderWithoutChangingInputOrNullValues() {
        List<TapRecordEvent> input = alternating();
        List<TapRecordEvent> output = planner.plan(input, table, stats);
        assertEquals(2, stats.repeatedGroups);
        assertEquals(3, stats.switches);
        assertTrue(stats.grouped);
        int pos = 0;
        for (int index : new int[]{0, 2, 1, 3}) assertSame(input.get(index), output.get(pos++));
        assertTrue(((TapUpdateRecordEvent) input.get(1)).getAfter().containsKey("a"));
    }

    @Test
    void unsafeOrUnprofitableCallsNeverQueryMetadata() throws Exception {
        for (TapRecordEvent last : Arrays.asList(row(1L, "a"), row("3", "a"), row(null, "a"),
                row(3, "a").before(Collections.singletonMap("id", 4)), row(3, "a").before(null),
                new TapInsertRecordEvent().init().after(row(3, "a").getAfter()),
                new TapDeleteRecordEvent().init().before(row(3, "a").getAfter()))) {
            List<TapRecordEvent> events = Arrays.asList(row(1, "a"), row(2, "b"), last);
            assertSame(events, planner.plan(events, table, stats));
        }
        List<TapRecordEvent> input = Arrays.asList(row(1, "a"), row(2, "a"), row(3, "b"));
        assertSame(input, planner.plan(input, table, stats));
        input = alternating();
        config.setWriteFormat("csv");
        assertSame(input, planner.plan(input, table, stats));
        config.setWriteFormat("json");
        config.setUniqueKeyType("Aggregate");
        assertSame(input, planner.plan(input, table, stats));
        verify(jdbc, never()).showCreateTable(anyString());
    }

    @Test
    void neverInfersPhysicalModelFromNodeConfiguration() {
        for (String ddl : Arrays.asList(null, "", DDL.replace("UNIQUE", "DUPLICATE"), DDL.replace("true", "false"),
                DDL.replace("bigint", "varchar(20)"), DDL.replace("NOT NULL", "NULL"),
                DDL.replace("`id`", "`other`"), DDL.replace("KEY(`id`)", "KEY(`id`, `a`)"),
                DDL.replace("PROPERTIES (", "PROPERTIES (\n\"function_column.sequence_col\" = \"a\","))) {
            assertFalse(DorisBatchPlanner.supportsGrouping(ddl, "id"));
        }
    }

    @Test
    void rechecksAfterDdlAndFallsBackOnDeniedMetadata() throws Exception {
        when(jdbc.showCreateTable("t")).thenReturn(DDL, DDL.replace("UNIQUE", "DUPLICATE"))
                .thenThrow(new SQLException("denied"));
        List<TapRecordEvent> input = alternating();
        assertNotSame(input, planner.plan(input, table, stats));
        assertSame(input, planner.plan(input, table, stats));
        assertSame(input, planner.plan(input, table, stats));
    }

    @Test
    void includesDelimitersAndAllowsOneOversizeRowToReplayAfterClear() throws Exception {
        JsonSerializer json = new JsonSerializer();
        DorisBatch batch = new DorisBatch(5, json);
        batch.write(json.batchStart());
        batch.addRow(new byte[]{'1'});
        assertTrue(batch.canWrite(1));   // [1,2]
        assertFalse(batch.canWrite(2));  // [1,22]
        batch.clear();
        byte[] large = new byte[12000];
        Arrays.fill(large, (byte) 'x');
        batch.write(json.batchStart());
        assertTrue(batch.canWrite(large.length));
        batch.addRow(large);
        assertFalse(batch.canWrite(1));
        batch.finish();
        ReplayableStreamLoadEntity entity = new ReplayableStreamLoadEntity(batch, new StreamLoadDiagnostics());
        batch.clear();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        entity.writeTo(body);
        assertEquals(large.length + 2, body.size());
        assertArrayEquals(body.toByteArray(), org.apache.http.util.EntityUtils.toByteArray(entity));
    }
}
