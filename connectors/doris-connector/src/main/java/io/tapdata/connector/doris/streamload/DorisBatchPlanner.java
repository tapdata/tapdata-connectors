package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.DorisJdbcContext;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;

import java.sql.SQLException;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Only permute independent updates within the current engine call. */
final class DorisBatchPlanner {
    private static final Pattern FIRST_KEY = Pattern.compile(
            "\\ACREATE TABLE `[^`]+` \\(\\s*`([^`]+)` bigint NOT NULL,", Pattern.CASE_INSENSITIVE);
    private static final Pattern UNIQUE = Pattern.compile(
            "^\\) ENGINE=OLAP\\s+UNIQUE KEY\\(`([^`]+)`\\)$", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);
    private static final Pattern MOW = Pattern.compile(
            "^\"enable_unique_key_merge_on_write\" = \"true\",?$", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);

    private final DorisJdbcContext jdbc;

    DorisBatchPlanner(DorisJdbcContext jdbc) {
        this.jdbc = jdbc;
    }

    List<TapRecordEvent> plan(List<TapRecordEvent> input, TapTable table, DorisWriteStats.Call stats) {
        if (input.size() < 2) return input;
        // Avoid building a group map for the common case of one stable set of columns.
        Set<String> previous = null;
        Set<Set<String>> seen = null;
        Set<Set<String>> repeated = null;
        boolean updates = true;
        for (TapRecordEvent event : input) {
            updates &= event instanceof TapUpdateRecordEvent;
            Set<String> columns = DorisStreamLoader.getDataColumns(event);
            if (previous != null && !previous.equals(columns)) {
                stats.switches++;
                if (seen == null) {
                    seen = new HashSet<>();
                    seen.add(previous);
                }
                if (!seen.add(columns)) {
                    if (repeated == null) repeated = new HashSet<>();
                    repeated.add(columns);
                }
            }
            previous = columns;
        }
        if (repeated == null) return input;
        stats.repeatedGroups = repeated.size();
        DorisConfig config = (DorisConfig) jdbc.getConfig();
        if (!updates || config.getWriteFormatEnum() != DorisConfig.WriteFormat.json
                || !DorisTableType.Unique.name().equals(config.getUniqueKeyType(table.getId()))) return input;
        Collection<String> keys = table.primaryKeys(true);
        if (keys == null || keys.size() != 1) return input;
        String key = keys.iterator().next();
        if (key == null || !table.getNameFieldMap().containsKey(key)) return input;

        Set<Long> ids = new HashSet<>();
        Map<Set<String>, List<TapRecordEvent>> groups = new LinkedHashMap<>();
        for (TapRecordEvent event : input) {
            TapUpdateRecordEvent update = (TapUpdateRecordEvent) event;
            Map<String, Object> after = update.getAfter();
            Long id = integer(after.get(key));
            if (id == null || update.getBefore() == null || !id.equals(integer(update.getBefore().get(key)))
                    || !ids.add(id) || !table.getNameFieldMap().keySet().containsAll(after.keySet())
                    || (event.getTableId() != null && !table.getId().equals(event.getTableId()))) return input;
            groups.computeIfAbsent(after.keySet(), ignored -> new ArrayList<>()).add(event);
        }

        // Never cache this across calls. DDL may have changed the physical model or key.
        try {
            if (!supportsGrouping(jdbc.showCreateTable(table.getId()), key)) return input;
        } catch (SQLException unavailable) {
            return input;
        }
        List<TapRecordEvent> result = new ArrayList<>(input.size());
        groups.values().forEach(result::addAll);
        stats.grouped = true;
        return result;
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
        TapUpdateRecordEvent update = (TapUpdateRecordEvent) event;
        Long id = integer(update.getAfter().get(key));
        return id != null && update.getBefore() != null && id.equals(integer(update.getBefore().get(key))) ? id : null;
    }

    private static Long integer(Object value) {
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        return null;
    }

    static boolean supportsGrouping(String ddl, String key) {
        if (ddl == null) return false;
        String lower = ddl.toLowerCase(Locale.ROOT);
        if (lower.contains("sequence_") || lower.contains("auto_increment") || lower.contains("generated always")
                || lower.contains("__doris_")) return false;
        Matcher first = FIRST_KEY.matcher(ddl);
        Matcher unique = UNIQUE.matcher(ddl);
        return first.find() && key.equals(first.group(1)) && unique.find() && key.equals(unique.group(1))
                && MOW.matcher(ddl).find();
    }
}
