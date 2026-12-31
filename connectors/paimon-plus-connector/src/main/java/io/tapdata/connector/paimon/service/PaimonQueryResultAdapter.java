package io.tapdata.connector.paimon.service;

import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;

final class PaimonQueryResultAdapter {
    private final PaimonFlinkSqlPlanner.Plan plan;
    private final List<Map<String, String>> columns = new ArrayList<>();

    PaimonQueryResultAdapter(PaimonFlinkSqlPlanner.Plan plan, ResolvedSchema schema) {
        this.plan = plan;
        for (int i = 0; i < plan.items.size(); i++) {
            PaimonFlinkSqlPlanner.Item item = plan.items.get(i);
            Map<String, String> column = new LinkedHashMap<>();
            column.put("name", plan.scalar ? "value" : item.label);
            column.put("type", item.exact ? "DECIMAL" : schema.getColumnDataTypes().get(i).getLogicalType().getTypeRoot().name());
            columns.add(column);
        }
    }

    List<Map<String, String>> columns() { return columns; }

    void collect(CloseableIterator<Row> rows, PaimonQueryLimits limits, PaimonQueryHandle handle, int batchSize) throws Exception {
        List<Map<String, Object>> batch = new ArrayList<>();
        long total = 0;
        while (true) {
            handle.check();
            if (!rows.hasNext()) break;
            handle.check();
            Row row = rows.next();
            if (++total > limits.maxResultRows) throw limits.exceeded("maxResultRows", limits.maxResultRows);
            if (plan.scalar) {
                handle.publish(row.getField(0));
                continue;
            }
            Map<String, Object> result = new LinkedHashMap<>();
            for (int i = 0; i < plan.items.size(); i++) {
                PaimonFlinkSqlPlanner.Item item = plan.items.get(i);
                result.put(item.label, adapt(row.getField(i), item.exact, item.date));
            }
            batch.add(result);
            if (batchSize > 0 && batch.size() == batchSize) {
                handle.publish(batch);
                batch = new ArrayList<>();
            }
        }
        handle.awaitTerminal();
        handle.check();
        if (!plan.scalar && (total == 0 || !batch.isEmpty())) handle.publish(batch);
    }

    static Object adapt(Object value, boolean exact, boolean castDate) {
        if (value == null) return null;
        if (exact) return new BigDecimal((String) value);
        if (value instanceof LocalDate && !castDate) return new java.sql.Date(((LocalDate) value).toEpochDay() * 86400000L);
        if (value instanceof LocalTime) return LocalDate.ofEpochDay(0).atTime((LocalTime) value);
        if (value instanceof Instant) return ((Instant) value).atZone(ZoneOffset.UTC);
        if (value instanceof byte[]) return ((byte[]) value).clone();
        return value;
    }
}
