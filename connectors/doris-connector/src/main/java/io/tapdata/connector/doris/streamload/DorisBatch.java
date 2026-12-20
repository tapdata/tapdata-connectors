package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** One table and column set. Store each serialized row once until the upload starts. */
final class DorisBatch {
    private static final Pattern VARCHAR_KEY = Pattern.compile(
            "\\ACREATE TABLE `[^`]+` \\(\\s*`([^`]+)` varchar\\((\\d{1,6})\\) NOT NULL,", Pattern.CASE_INSENSITIVE);
    private static final Pattern UNIQUE = Pattern.compile(
            "^\\) ENGINE=OLAP\\s+UNIQUE KEY\\(`([^`]+)`\\)$", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);
    private static final Pattern MOW = Pattern.compile(
            "^\"enable_unique_key_merge_on_write\" = \"true\",?$", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);
    private static final Pattern SAFE_KEY = Pattern.compile("[A-Za-z0-9_-]+");

    final TapTable table;
    final Set<String> columns;
    final DorisWindowFile.Part disk;
    private final List<byte[]> rows = new ArrayList<>();
    private final byte[] start;
    private final byte[] separator;
    private final byte[] end;
    private long size;
    private final String key;
    private Set<String> ids;
    private int longest;

    DorisBatch(TapTable table, Set<String> columns, MessageSerializer serializer, boolean unique, DorisWindowFile.Part disk) {
        this.disk = disk;
        this.table = table;
        this.columns = new HashSet<>(columns);
        start = serializer.batchStart();
        separator = serializer.lineEnd();
        end = serializer.batchEnd();
        size = start.length + end.length;
        Collection<String> keys = table.primaryKeys(true);
        key = keys != null && keys.size() == 1 ? keys.iterator().next() : null;
        if (unique && serializer instanceof JsonSerializer && key != null
                && columns.contains(key) && table.getNameFieldMap().containsKey(key)) ids = new HashSet<>();
    }

    long size() {
        return size;
    }

    DorisBatch jsonPart(int from, long limit, MessageSerializer serializer) {
        if (from == 0 && size <= limit) return this;
        DorisBatch part = new DorisBatch(table, columns, serializer, false, disk == null ? null : disk.emptyPart(serializer));
        for (int i = from; i < rows(); i++) {
            int bytes = disk == null ? rows.get(i).length : disk.row(i).size;
            long next = part.size + (i == from ? 0 : separator.length) + bytes;
            if (next > limit) break;
            if (disk == null) part.rows.add(rows.get(i));
            else part.disk.addSlice(disk.row(i));
            part.size = next;
        }
        if (part.rows() == 0) throw new IllegalArgumentException("One JSON row exceeds Doris request limit of " + limit + " bytes");
        return part;
    }

    int rows() {
        return disk == null ? rows.size() : disk.rows();
    }

    boolean fits(int bytes, long limit) {
        return size + separator.length + bytes <= limit;
    }

    void add(TapRecordEvent event, byte[] row) {
        if (rows() > 0) size += separator.length;
        size += row.length;
        if (disk == null) rows.add(row);
        else disk.add(row);
        if (ids == null) return;
        Object value = null;
        if (event instanceof TapInsertRecordEvent) value = ((TapInsertRecordEvent) event).getAfter().get(key);
        if (event instanceof TapUpdateRecordEvent) {
            TapUpdateRecordEvent update = (TapUpdateRecordEvent) event;
            value = update.getAfter().get(key);
            if (update.getBefore() != null && update.getBefore().containsKey(key)
                    && !java.util.Objects.equals(value, update.getBefore().get(key))) value = null;
        }
        // Avoid conversions, padding and truncation that could make distinct values alias.
        if (!(value instanceof String) || !SAFE_KEY.matcher((String) value).matches() || !ids.add((String) value)) {
            ids = null;
        } else {
            longest = Math.max(longest, ((String) value).length());
        }
    }

    byte[] body() {
        ByteBuffer out = ByteBuffer.allocate(Math.toIntExact(size)).put(start);
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) out.put(separator);
            out.put(rows.get(i));
        }
        return out.put(end).array();
    }

    // Do not trust a logical key alone. Verify the current physical table on the upload worker.
    private int keyWidth(DorisJdbcContext jdbc) {
        String ddl;
        try {
            ddl = jdbc.showCreateTable(table.getId());
        } catch (SQLException unavailable) {
            return 0;
        }
        if (ddl == null) return 0;
        String lower = ddl.toLowerCase(java.util.Locale.ROOT);
        if (lower.contains("sequence_") || lower.contains("auto_increment") || lower.contains("generated always")
                || lower.contains("__doris_")) return 0;
        Matcher field = VARCHAR_KEY.matcher(ddl);
        Matcher unique = UNIQUE.matcher(ddl);
        if (!field.find() || !key.equals(field.group(1)) || !unique.find()
                || !key.equals(unique.group(1)) || !MOW.matcher(ddl).find()) return 0;
        return Integer.parseInt(field.group(2));
    }

    // Merge A/B/A column runs only within a range of independent keys.
    static List<DorisBatch> compact(List<DorisBatch> batches, DorisJdbcContext jdbc, long limit) {
        if (batches.size() < 3) return batches;
        DorisBatch first = batches.get(0);
        if (first.key == null || !hasRepeatedColumns(batches)) return batches;
        int width = first.keyWidth(jdbc);
        if (width == 0) return batches;
        List<DorisBatch> ordered = new ArrayList<>();
        Map<Set<String>, DorisBatch> open = new HashMap<>();
        Set<String> seen = new HashSet<>();
        for (DorisBatch batch : batches) {
            boolean independent = batch.table == first.table && first.key.equals(batch.key)
                    && batch.ids != null && batch.longest <= width;
            if (!independent || batch.ids.stream().anyMatch(seen::contains)) {
                open.clear();
                seen.clear();
            }
            if (!independent) {
                ordered.add(batch);
                continue;
            }
            seen.addAll(batch.ids);
            DorisBatch previous = open.get(batch.columns);
            if (previous == null || !previous.append(batch, limit)) {
                open.put(batch.columns, batch);
                ordered.add(batch);
            }
        }
        return ordered;
    }

    // A table split only for size, or with no recurring column set, needs no metadata query.
    private static boolean hasRepeatedColumns(List<DorisBatch> batches) {
        Set<Set<String>> columns = new HashSet<>();
        Set<String> last = null;
        for (DorisBatch batch : batches) {
            if (batch.ids == null) {
                columns.clear();
                last = null;
                continue;
            }
            if (!batch.columns.equals(last) && !columns.add(batch.columns)) {
                return true;
            }
            last = batch.columns;
        }
        return false;
    }

    private boolean append(DorisBatch next, long limit) {
        long combined = size + separator.length + next.size - start.length - end.length;
        if (combined > limit) return false;
        if (disk == null) rows.addAll(next.rows);
        else disk.append(next.disk);
        size = combined;
        return true;
    }
}
