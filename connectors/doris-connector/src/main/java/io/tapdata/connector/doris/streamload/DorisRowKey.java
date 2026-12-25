package io.tapdata.connector.doris.streamload;

import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Key values must compare exactly as they will after JSON conversion in Doris. */
final class DorisRowKey {
    private static final Pattern UNIQUE = Pattern.compile(
            "^\\) ENGINE=OLAP\\s+UNIQUE KEY\\(([^\\r\\n]+)\\)$", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);
    private static final Pattern MOW = Pattern.compile(
            "^\"enable_unique_key_merge_on_write\" = \"true\",?$", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);
    private static final Pattern FIELD = Pattern.compile(
            "\\s*`([^`]+)` (tinyint|smallint|int|bigint|varchar\\((\\d{1,6})\\)) NOT NULL,", Pattern.CASE_INSENSITIVE);
    private static final Pattern SAFE = Pattern.compile("[A-Za-z0-9_-]+");

    private DorisRowKey() {}

    // Snapshot only immutable key components, never the mutable event or its maps.
    static Object capture(TapRecordEvent event, DorisWriteSchema schema) {
        if (event.getTableId() != null && !event.getTableId().equals(schema.tableId)) return null;
        Map<String, Object> before = null;
        Map<String, Object> keyImage;
        if (event instanceof TapInsertRecordEvent) {
            keyImage = ((TapInsertRecordEvent) event).getAfter();
        } else if (event instanceof TapDeleteRecordEvent) {
            keyImage = ((TapDeleteRecordEvent) event).getBefore();
        } else if (event instanceof TapUpdateRecordEvent) {
            before = ((TapUpdateRecordEvent) event).getBefore();
            keyImage = ((TapUpdateRecordEvent) event).getAfter();
            if (before == null) return null;
        } else {
            return null;
        }
        if (keyImage == null) return null;
        List<String> keys = schema.keys();
        List<Object> tuple = keys.size() > 1 ? new ArrayList<>(keys.size()) : null;
        for (String key : keys) {
            Object value = normalize(keyImage.get(key));
            if (value == null || (before != null && !value.equals(normalize(before.get(key))))) return null;
            if (tuple == null) return value;
            tuple.add(value);
        }
        return tuple;
    }

    private static Object normalize(Object value) {
        if (value instanceof String) return SAFE.matcher((String) value).matches() ? value : null;
        return DorisBatchPlanner.integer(value);
    }

    // Reject unknown DDL forms. The key declaration and the leading physical fields must agree.
    static int[] verify(String ddl, DorisWriteSchema schema) {
        if (ddl == null || !ddl.startsWith("CREATE TABLE `")) return null;
        String lower = ddl.toLowerCase(Locale.ROOT);
        if (lower.contains("sequence_") || lower.contains("auto_increment")
                || lower.contains("generated always") || lower.contains("__doris_")) return null;
        Matcher unique = UNIQUE.matcher(ddl);
        if (!unique.find() || !MOW.matcher(ddl).find()) return null;
        String[] physical = unique.group(1).split(",\\s*");
        if (physical.length != schema.keys().size()) return null;
        int start = ddl.indexOf("` (");
        if (start < 0) return null;
        int[] widths = new int[physical.length];
        Matcher field = FIELD.matcher(ddl);
        int pos = start + 3;
        for (int i = 0; i < widths.length; i++) {
            String key = schema.keys().get(i);
            if (!physical[i].equals("`" + key + "`") || !field.region(pos, ddl.length()).lookingAt()
                    || !key.equals(field.group(1))) return null;
            String type = field.group(2).toLowerCase(Locale.ROOT);
            if (!type.equalsIgnoreCase(schema.typeOf(key))) return null;
            switch (type) {
                case "tinyint": widths[i] = -8; break;
                case "smallint": widths[i] = -16; break;
                case "int": widths[i] = -32; break;
                case "bigint": widths[i] = -64; break;
                default: widths[i] = Integer.parseInt(field.group(3));
            }
            pos = field.end();
        }
        return widths;
    }

    static boolean valid(Object key, int[] widths) {
        if (key == null) return false;
        for (int i = 0; i < widths.length; i++) {
            Object value = widths.length == 1 ? key : ((List<?>) key).get(i);
            if (widths[i] > 0) {
                if (!(value instanceof String) || ((String) value).length() > widths[i]) return false;
            } else {
                if (!(value instanceof Long)) return false;
                int shift = 64 + widths[i];
                long id = (Long) value;
                if ((id << shift >> shift) != id) return false;
            }
        }
        return true;
    }
}
