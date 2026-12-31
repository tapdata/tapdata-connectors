package io.tapdata.connector.paimon.service;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.types.Row;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.util.*;

/** A single, forward-only guard between WHERE and the first reducing/buffering operation. */
final class PaimonQueryGuard extends AbstractStreamOperator<Row>
        implements OneInputStreamOperator<Row, Row>, BoundedOneInput {
    static final class Exceeded extends IllegalStateException {
        final String parameter;
        final long limit, actual;
        Exceeded(String parameter, long limit, long actual) {
            super("Paimon query exceeded " + parameter + "=" + limit + " at " + actual);
            this.parameter = parameter;
            this.limit = limit;
            this.actual = actual;
        }
    }

    private final long scan;
    private final int groupCap, resultCap, bufferCap;
    private final boolean aggregate, ordered;
    private final int[] indexes;
    private final boolean[] dates;
    private transient long seen;
    private transient boolean ended;
    private final Set<List<Object>> groups = new HashSet<>();

    PaimonQueryGuard(PaimonQueryLimits limits, PaimonFlinkSqlPlanner.Plan plan, List<String> fields) {
        // HEAD would materialize the whole input across a blocking batch exchange, even at parallelism 1.
        setChainingStrategy(ChainingStrategy.ALWAYS);
        scan = limits.maxScanRows;
        groupCap = limits.maxGroups;
        resultCap = limits.maxResultRows;
        bufferCap = limits.maxBufferedRows;
        ordered = plan.ordered;
        aggregate = plan.aggregate;
        indexes = new int[plan.groups.size()];
        dates = new boolean[indexes.length];
        for (int i = 0; i < indexes.length; i++) {
            String key = plan.groups.get(i);
            dates[i] = key.startsWith("CAST(");
            if (dates[i]) key = key.substring(5, key.length() - " AS DATE)".length());
            indexes[i] = -1;
            for (int j = 0; j < fields.size(); j++) {
                if (PaimonFlinkSqlPlanner.quote(fields.get(j)).equals(key)) indexes[i] = j;
            }
            if (indexes[i] < 0) throw new IllegalArgumentException("Unbound GROUP BY column");
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        if (getRuntimeContext().getNumberOfParallelSubtasks() != 1) throw new IllegalStateException("Expected single input");
    }

    @Override
    public void processElement(StreamRecord<Row> element) {
        check(element.getValue());
        output.collect(element);
    }

    void check(Row row) {
        if (++seen > scan) throw new Exceeded("maxScanRows", scan, seen);
        if (!aggregate) checkResults(seen);
        if (indexes.length == 0) return;
        List<Object> key = new ArrayList<>(indexes.length);
        for (int i = 0; i < indexes.length; i++) {
            Object part = row.getField(indexes[i]);
            if (dates[i] && part instanceof LocalDateTime) part = ((LocalDateTime) part).toLocalDate();
            if (part instanceof byte[]) part = ByteBuffer.wrap(((byte[]) part).clone());
            if (part instanceof Float && (Float) part == 0f) part = 0f;
            if (part instanceof Double && (Double) part == 0d) part = 0d;
            key.add(part);
        }
        if (groups.size() >= groupCap && !groups.contains(key)) throw new Exceeded("maxGroups", groupCap, groupCap + 1L);
        groups.add(key);
    }

    @Override
    public void endInput() {
        ended = true;
        if (aggregate) checkResults(indexes.length == 0 ? 1 : groups.size());
    }

    @Override
    public void close() throws Exception {
        try {
            if (!ended) wakeBlockedFetcher();
        } finally {
            super.close();
        }
    }

    // Paimon 1.3.2 wakeUp() sets a flag without signalling Pool.pollEntry(10s).
    // A cancelled chain holds the sole iterator. Wake only that exact job/task's
    // fetcher in the pool wait, before Flink closes its source and joins the thread.
    private void wakeBlockedFetcher() {
        Thread task = Thread.currentThread();
        if (!task.getName().contains("PaimonQueryLimits-")) return;
        String fetcher = "Source Data Fetcher for " + task.getName();
        ThreadGroup group = task.getThreadGroup();
        Thread[] threads = new Thread[group.activeCount() + 8];
        int count = group.enumerate(threads, false);
        for (int i = 0; i < count; i++) {
            Thread thread = threads[i];
            if (!fetcher.equals(thread.getName()) || thread.getContextClassLoader() != getRuntimeContext().getUserCodeClassLoader()) continue;
            for (StackTraceElement frame : thread.getStackTrace()) {
                if ("org.apache.paimon.utils.Pool".equals(frame.getClassName()) && "pollEntry".equals(frame.getMethodName())) {
                    thread.interrupt();
                    return;
                }
            }
        }
    }

    private void checkResults(long count) {
        if (count > resultCap) throw new Exceeded("maxResultRows", resultCap, count);
        if (ordered && count > bufferCap) throw new Exceeded("maxBufferedRows", bufferCap, count);
    }
}
