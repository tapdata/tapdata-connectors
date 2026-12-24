package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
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
    private final long limit;
    final DorisWindowFile.Part disk;
    private final int startLength;
    private final byte[] separator;
    private final byte[] end;
    private final List<byte[]> segments = new ArrayList<>();
    private long length;
    private int rows;
    private final String key;
    private Set<String> ids;
    private int longest;

    DorisBatch(long limit, MessageSerializer serializer) {
        this(limit, serializer, null);
    }

    DorisBatch(long limit, MessageSerializer serializer, DorisWindowFile.Part disk) {
        this(limit, serializer, disk, null, null, false);
    }

    DorisBatch(long limit, MessageSerializer serializer, DorisWindowFile.Part disk,
               TapTable table, Set<String> columns, boolean unique) {
        this.table = table;
        this.columns = columns == null ? Collections.emptySet() : new HashSet<>(columns);
        Collection<String> keys = table == null ? null : table.primaryKeys(true);
        key = keys != null && keys.size() == 1 ? keys.iterator().next() : null;
        if (unique && serializer instanceof JsonSerializer && key != null
                && this.columns.contains(key) && table.getNameFieldMap().containsKey(key)) ids = new HashSet<>();
        this.disk = disk;
        this.limit = limit;
        startLength = serializer.batchStart().length;
        separator = serializer.lineEnd();
        end = serializer.batchEnd();
    }

    boolean canWrite(int bytes) {
        // A single oversize record travels alone, without waiting for a buffer to drain.
        return rows == 0 || length + separator.length + bytes + end.length <= limit;
    }

    void addRow(byte[] bytes) {
        if (rows++ > 0) write(separator);
        if (disk == null) {
            write(bytes);
        } else {
            disk.add(bytes);
            length += bytes.length;
        }
    }

    // Both open JSON batches have a leading '[' and no closing ']' yet.
    boolean appendJson(DorisBatch other) {
        long bytes = other.length - other.startLength;
        if (length + separator.length + bytes + end.length > limit) return false;
        write(separator);
        if (disk == null) {
            for (int i = 1; i < other.segments.size(); i++) write(other.segments.get(i));
        } else {
            disk.append(other.disk);
            length += bytes;
        }
        rows += other.rows;
        return true;
    }

    void write(byte[] bytes) {
        if (disk == null && bytes.length > 0) segments.add(bytes);
        length += bytes.length;
    }

    DorisBatch jsonPart(int from, long max, MessageSerializer serializer) {
        if (from == 0 && length + end.length <= max) return this;
        DorisBatch part = new DorisBatch(max, serializer, disk == null ? null : disk.emptyPart(serializer));
        part.write(serializer.batchStart());
        for (int i = from; i < rows; i++) {
            // A JSON array stores the opening bracket, then alternating rows and commas.
            byte[] row = disk == null ? segments.get(1 + 2 * i) : null;
            int bytes = disk == null ? row.length : disk.row(i).size;
            if (part.length + (i == from ? 0 : separator.length) + bytes + end.length > max) break;
            if (disk == null) {
                part.addRow(row);
            } else {
                if (part.rows++ > 0) part.length += separator.length;
                part.disk.addSlice(disk.row(i));
                part.length += bytes;
            }
        }
        if (part.rows == 0) throw new IllegalArgumentException("One JSON row exceeds Doris request limit of " + max + " bytes");
        return part;
    }

    int rows() {
        return rows;
    }

    void finish() {
        write(end);
    }

    long getContentLength() {
        return length;
    }

    byte[][] snapshot() {
        return segments.toArray(new byte[segments.size()][]);
    }

    void clear() {
        segments.clear();
        length = 0;
        rows = 0;
    }

    void add(TapRecordEvent event, byte[] row) {
        addRow(row);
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
    static List<DorisBatch> compact(List<DorisBatch> batches, DorisJdbcContext jdbc) {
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
            if (previous == null || !previous.appendJson(batch)) {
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
}
