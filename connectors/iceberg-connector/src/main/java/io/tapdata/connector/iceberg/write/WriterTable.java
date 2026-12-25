package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/** Table view for Iceberg builders that eagerly parse defaults before accepting overrides. */
final class WriterTable {
    private WriterTable() {}

    static Table forHandle(TableHandle handle) {
        Table table = handle.table();
        Map<String, String> properties = new LinkedHashMap<>(table.properties());
        String fallback = handle.format().tablePropertyValue();
        // Keep valid defaults so the explicit data/delete format setters choose the actual writer.
        properties.computeIfPresent(TableProperties.DEFAULT_FILE_FORMAT, (k, v) -> safeDefault(v, fallback));
        properties.computeIfPresent(TableProperties.DELETE_DEFAULT_FILE_FORMAT, (k, v) -> safeDefault(v, fallback));
        Map<String, String> snapshot = Map.copyOf(properties);
        return (Table) Proxy.newProxyInstance(
                Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if ("properties".equals(method.getName())) {
                        return snapshot;
                    }
                    try {
                        return method.invoke(table, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static String safeDefault(String value, String fallback) {
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "parquet", "orc", "avro" -> normalized;
            default -> fallback;
        };
    }
}
