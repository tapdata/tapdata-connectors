package io.tapdata.connector.iceberg.table;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.Objects;
import java.util.Set;

/**
 * Snapshot view of a resolved Iceberg target table.
 */
public final class TableHandle {

    private final TableIdentifier id;
    private final Table table;

    public TableHandle(TableIdentifier id, Table table) {
        this.id = Objects.requireNonNull(id, "id");
        this.table = Objects.requireNonNull(table, "table");
    }

    public TableIdentifier id() {
        return id;
    }

    public Table table() {
        return table;
    }

    public int formatVersion() {
        return TableUtil.formatVersion(table);
    }

    public Schema schema() {
        return table.schema();
    }

    public PartitionSpec spec() {
        return table.spec();
    }

    public Set<String> identifierFields() {
        return table.schema().identifierFieldNames();
    }

    public void refresh() {
        table.refresh();
    }
}
