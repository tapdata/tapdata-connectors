package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;

/** Plan requests in table order for both buffered and immediate writes. */
final class DorisBatchPlanner {
    private static final int MAX_LOGGED_GROUPS = 16;
    private final List<DorisBatch> requests = new ArrayList<>();
    private static final class KeyState {
        int request = -1;
        int count;
        int[] byGroup;
    }

    private static final class ColumnGroup {
        final NavigableSet<Integer> indices = new TreeSet<>();
        final int index;
        // Keep rare shapes sparse instead of growing every key's array to the window's width.
        private Map<KeyState, int[]> overflow;
        int maximum = 1;

        ColumnGroup(int index) {
            this.index = index;
        }

        int incrementOverflow(KeyState key) {
            if (overflow == null) overflow = new IdentityHashMap<>(1);
            return ++overflow.computeIfAbsent(key, ignored -> new int[1])[0];
        }
    }

    private final Map<Object, KeyState> last = new HashMap<>();
    private final Map<Set<String>, ColumnGroup> available = new LinkedHashMap<>();
    private int longest;
    int distinctKeys = -1;
    int maxEventsPerKey = -1;
    String maxEventsPerKeyAndColumns = "NA";
    int lowerBoundLoads = -1;
    int savedRequests;
    int repeatedKeys;
    int collapsedRows;
    String keepLastReason = "not-applicable";
    int unsafeRows;
    int unverifiedRows;

    List<DorisBatch> plan(List<DorisBatch> parts, DorisJdbcContext jdbc, MessageSerializer serializer,
                          boolean keepLastUpdate) {
        if (keepLastUpdate && parts.size() > 1) keepLastReason = "multiple-parts";
        if (parts.size() == 1 && parts.get(0).rows() == 1 && parts.get(0).keys() != null
                && parts.get(0).keys().get(0) != null) {
            // One row needs one request without any additional metadata query.
            distinctKeys = maxEventsPerKey = lowerBoundLoads = 1;
            maxEventsPerKeyAndColumns = "[1]";
        }
        for (int start = 0; start < parts.size();) {
            int end = start + 1;
            DorisWriteSchema schema = parts.get(start).schema;
            while (end < parts.size() && schema.equals(parts.get(end).schema)) end++;
            planSchema(parts.subList(start, end), jdbc, serializer, start == 0 && end == parts.size(),
                    keepLastUpdate && parts.size() == 1);
            start = end;
        }
        return requests;
    }

    private void planSchema(List<DorisBatch> parts, DorisJdbcContext jdbc, MessageSerializer serializer,
                            boolean singleSchema, boolean keepLastUpdate) {
        DorisBatch first = parts.get(0);
        if (first.keys() == null || (parts.size() == 1 && (first.rows() == 1
                || (!first.keys().contains(null) && new HashSet<>(first.keys()).size() == first.rows())))) {
            requests.addAll(parts);
            return;
        }
        String ddl;
        try {
            ddl = jdbc.showCreateTable(first.schema.tableId);
        } catch (SQLException unavailable) {
            ddl = null;
        }
        int[] widths = DorisRowKey.verify(ddl, first.schema);
        if (widths == null) {
            if (keepLastUpdate) keepLastReason = "unverified-key";
            for (DorisBatch part : parts) unverifiedRows += part.rows();
            requests.addAll(parts);
            return;
        }

        // One original part guarantees the same schema and projected columns for the whole window.
        if (keepLastUpdate && planLastUpdates(first, ddl, widths, serializer)) return;

        int startPart = 0;
        int startRow = 0;
        int startRequest = requests.size();
        for (int p = 0; p < parts.size(); p++) {
            DorisBatch part = parts.get(p);
            DorisBatch fallback = null;
            ColumnGroup group = null;
            for (int i = 0; i < part.rows(); i++) {
                Object key = part.keys().get(i);
                if (!DorisRowKey.valid(key, widths)) {
                    // Preserve contiguous unplannable rows and never move other rows across them.
                    unsafeRows++;
                    if (fallback == null) {
                        finishRun(parts, startPart, startRow, p, i, startRequest, serializer);
                        group = null;
                        fallback = part.emptyJson(serializer);
                        requests.add(fallback);
                    }
                    fallback.copyRow(part, i);
                    startPart = p;
                    startRow = i + 1;
                    startRequest = requests.size();
                    continue;
                }
                fallback = null;
                // All rows in a part share the same columns. Reuse the lookup until a boundary.
                if (group == null) {
                    group = available.get(part.columns);
                    if (group == null) {
                        group = new ColumnGroup(available.size());
                        available.put(part.columns, group);
                    }
                }
                KeyState state = last.computeIfAbsent(key, ignored -> new KeyState());
                if (state.count > 0) repeatedKeys++;
                longest = Math.max(longest, ++state.count);
                if (singleSchema && unsafeRows == 0 && (state.count > 1 || group.index >= MAX_LOGGED_GROUPS)) {
                    recordGroup(state, group);
                }
                NavigableSet<Integer> indices = group.indices;
                // A later key can reuse the early requests of a long hot-key chain.
                Integer index = indices.higher(state.request);
                if (index != null && !requests.get(index).canWrite(part.rowSize(i))) {
                    indices.remove(index);
                    index = null;
                }
                if (index == null) {
                    index = requests.size();
                    requests.add(part.emptyJson(serializer));
                    indices.add(index);
                }
                requests.get(index).copyRow(part, i);
                state.request = index;
            }
        }
        int end = parts.size() - 1;
        if (singleSchema && unsafeRows == 0) summarize();
        finishRun(parts, startPart, startRow, end, parts.get(end).rows(), startRequest, serializer);
    }

    private boolean planLastUpdates(DorisBatch part, String ddl, int[] widths, MessageSerializer serializer) {
        // Conservatively exclude the standard JS soft-delete marker and automatic timestamp updates.
        if (part.columns.stream().anyMatch("is_delete"::equalsIgnoreCase)
                || ddl.toLowerCase(Locale.ROOT).contains("on update")) {
            keepLastReason = "update-side-effects";
            return false;
        }
        // Check the entire window before discarding anything. A single unsafe key restores
        // the original plan, including updates preceding the unsafe row.
        for (Object key : part.keys()) {
            if (!DorisRowKey.valid(key, widths)) {
                keepLastReason = "unsafe-key";
                return false;
            }
        }
        for (Object key : part.keys()) {
            KeyState state = last.computeIfAbsent(key, ignored -> new KeyState());
            maxEventsPerKey = Math.max(maxEventsPerKey, ++state.count);
        }
        distinctKeys = last.size();
        collapsedRows = part.rows() - distinctKeys;
        repeatedKeys = collapsedRows;
        keepLastReason = collapsedRows == 0 ? "unique-keys" : "collapsed";
        maxEventsPerKeyAndColumns = "[" + maxEventsPerKey + "]";
        lowerBoundLoads = 1;
        if (collapsedRows == 0) {
            requests.add(part);
        } else {
            // Scan in source order. Only the last occurrence reaches zero. The subset fits
            // the original part and reuses its serialized rows or sealed disk slices.
            DorisBatch retained = part.emptyJson(serializer);
            for (int i = 0; i < part.rows(); i++) {
                if (--last.get(part.keys().get(i)).count == 0) retained.copyRow(part, i);
            }
            requests.add(retained);
        }
        last.clear();
        return true;
    }

    // Count when planning, never on admission or retries. Use a key's existing count
    // until it actually appears under two different column sets.
    private void recordGroup(KeyState state, ColumnGroup group) {
        int frequency = state.count;
        if (state.count > 1 && available.size() > 1) {
            if (state.byGroup == null) {
                ColumnGroup previous = available.get(requests.get(state.request).columns);
                if (previous != group) {
                    state.byGroup = new int[Math.min(MAX_LOGGED_GROUPS, available.size())];
                    if (previous.index < MAX_LOGGED_GROUPS) state.byGroup[previous.index] = state.count - 1;
                }
            }
            if (state.byGroup != null && group.index < MAX_LOGGED_GROUPS) {
                if (state.byGroup.length <= group.index) {
                    state.byGroup = Arrays.copyOf(state.byGroup, Math.min(MAX_LOGGED_GROUPS, available.size()));
                }
                frequency = ++state.byGroup[group.index];
            }
        }
        if (group.index >= MAX_LOGGED_GROUPS) frequency = group.incrementOverflow(state);
        group.maximum = Math.max(group.maximum, frequency);
    }

    private void summarize() {
        distinctKeys = last.size();
        maxEventsPerKey = longest;
        int bound = 0;
        StringJoiner maxima = new StringJoiner(",", "[", "]");
        for (ColumnGroup group : available.values()) {
            if (group.index < MAX_LOGGED_GROUPS) maxima.add(Integer.toString(group.maximum));
            bound += group.maximum;
        }
        if (available.size() > MAX_LOGGED_GROUPS) maxima.add("+" + (available.size() - MAX_LOGGED_GROUPS) + "more");
        maxEventsPerKeyAndColumns = maxima.toString();
        lowerBoundLoads = Math.max(longest, bound);
    }

    // Only a single verified run has a window-wide bound. Otherwise use the run's own limits.
    private void finishRun(List<DorisBatch> parts, int startPart, int startRow, int endPart, int endRow,
                           int startRequest, MessageSerializer serializer) {
        int count = requests.size() - startRequest;
        boolean tryAgain = longest > 1 && available.size() > 1
                && count > Math.max(longest, available.size())
                && (lowerBoundLoads < 0 || count > lowerBoundLoads);
        last.clear();
        available.clear();
        longest = 0;
        if (!tryAgain) return;

        // Build per-key queues backwards so each head knows its remaining length.
        // Nodes refer to the existing bytes or disk slices, never the mutable events.
        Map<Object, Row> heads = new HashMap<>();
        int order = 0;
        for (int p = endPart; p >= startPart; p--) {
            DorisBatch part = parts.get(p);
            int from = p == startPart ? startRow : 0;
            int to = p == endPart ? endRow : part.rows();
            for (int i = to - 1; i >= from; i--) {
                Object key = part.keys().get(i);
                heads.put(key, new Row(part, i, --order, heads.get(key)));
            }
        }
        ReadyRows ready = new ReadyRows();
        heads.values().forEach(ready::add);
        heads.clear();
        List<DorisBatch> candidate = new ArrayList<>();
        while (!ready.priority.isEmpty()) {
            // Detach the entire group before advancing any key, even when
            // its next update uses exactly the same columns.
            List<Row> group = ready.take();
            DorisBatch request = null;
            for (Row row : group) {
                if (request == null || !request.canWrite(row.part.rowSize(row.index))) {
                    if (candidate.size() + 1 >= count) return;
                    request = row.part.emptyJson(serializer);
                    candidate.add(request);
                }
                request.copyRow(row.part, row.index);
                if (row.next != null) ready.add(row.next);
            }
        }
        savedRequests += count - candidate.size();
        requests.subList(startRequest, requests.size()).clear();
        requests.addAll(candidate);
    }

    private static final class Row {
        final DorisBatch part;
        final int index;
        final int order;
        final Row next;
        final int remaining;

        Row(DorisBatch part, int index, int order, Row next) {
            this.part = part;
            this.index = index;
            this.order = order;
            this.next = next;
            this.remaining = next == null ? 1 : next.remaining + 1;
        }
    }

    private static final class ReadyRows {
        final NavigableSet<Row> priority = new TreeSet<>(Comparator
                .comparingInt((Row row) -> row.remaining).reversed().thenComparingInt(row -> row.order));
        final Map<Set<String>, List<Row>> groups = new HashMap<>();

        void add(Row row) {
            priority.add(row);
            groups.computeIfAbsent(row.part.columns, ignored -> new ArrayList<>()).add(row);
        }

        List<Row> take() {
            List<Row> group = groups.remove(priority.first().part.columns);
            for (Row row : group) priority.remove(row);
            group.sort(Comparator.comparingInt(row -> row.order));
            return group;
        }
    }
    // Only combine distinct keys. A changed key, a conversion or a composite
    // key could make two otherwise independent calls update the same row.
    static Long singleKey(TapTable table, TapRecordEvent event) {
        Collection<String> keys = table.primaryKeys(true);
        if (keys == null || keys.size() != 1) return null;
        String key = keys.iterator().next();
        if (!table.getNameFieldMap().containsKey(key)
                || !"bigint".equalsIgnoreCase(table.getNameFieldMap().get(key).getDataType())) return null;
        if (event instanceof TapInsertRecordEvent) return integer(((TapInsertRecordEvent) event).getAfter().get(key));
        if (event instanceof TapDeleteRecordEvent) return integer(((TapDeleteRecordEvent) event).getBefore().get(key));
        if (!(event instanceof TapUpdateRecordEvent)) return null;
        return stableUpdateKey((TapUpdateRecordEvent) event, key);
    }

    static Long stableUpdateKey(TapUpdateRecordEvent update, String key) {
        Long id = integer(update.getAfter().get(key));
        return id != null && update.getBefore() != null && id.equals(integer(update.getBefore().get(key))) ? id : null;
    }

    static Long integer(Object value) {
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        return null;
    }
}
