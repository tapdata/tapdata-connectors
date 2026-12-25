package io.tapdata.connector.iceberg.table;

import io.tapdata.connector.iceberg.config.DataFileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.Objects;
import java.util.Set;

/**
 * Snapshot view of a resolved Iceberg target table.
 *
 * <p>The file format is fixed when the handle is created: {@link #refresh()} reloads metadata, but a
 * task keeps writing with the format it started with even if another engine changes the table's
 * default format meanwhile.
 */
public final class TableHandle {

    private final TableIdentifier id;
    private final Table table;
    private final DataFileFormat format;

    /** Handle that writes with the format the table itself declares. */
    public TableHandle(TableIdentifier id, Table table) {
        this(id, table, DataFileFormat.resolveExisting(table, null));
    }

    public TableHandle(TableIdentifier id, Table table, DataFileFormat format) {
        this.id = Objects.requireNonNull(id, "id");
        this.table = Objects.requireNonNull(table, "table");
        this.format = Objects.requireNonNull(format, "format");
    }

    public TableIdentifier id() {
        return id;
    }

    public Table table() {
        return table;
    }

    public DataFileFormat format() {
        return format;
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
