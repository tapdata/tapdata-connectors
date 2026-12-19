package io.tapdata.connector.iceberg.table;

import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.DataFileFormat;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Resolves, creates, drops, and validates format versions and file formats for Iceberg target tables.
 */
public class TableResolver {

    private final CatalogHandle catalogHandle;
    private final IcebergConfig config;
    private final Log log;
    private final Map<TableIdentifier, DataFileFormat> sessionFormats = new ConcurrentHashMap<>();

    public TableResolver(CatalogHandle catalogHandle, IcebergConfig config, Log log) {
        this.catalogHandle = Objects.requireNonNull(catalogHandle, "catalogHandle");
        this.config = Objects.requireNonNull(config, "config");
        this.log = log;
    }

    public TableIdentifier identifierOf(String tableName) {
        if (tableName == null || tableName.trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID, "Table name cannot be blank");
        }
        String trimmed = tableName.trim();
        int dot = trimmed.indexOf('.');
        if (dot > 0 && dot < trimmed.length() - 1) {
            return TableIdentifier.of(
                    Namespace.of(trimmed.substring(0, dot)), trimmed.substring(dot + 1));
        }
        return TableIdentifier.of(Namespace.of(config.getNamespace()), trimmed);
    }

    public boolean exists(TableIdentifier id) {
        return catalogHandle.catalog().tableExists(id);
    }

    public TableHandle load(TableIdentifier id) {
        Table table = loadForDiscovery(id);
        validateFormatVersion(table);
        // A commit refreshes the cached Table in place. Pin only the physical format.
        DataFileFormat format = sessionFormats.computeIfAbsent(id, key -> {
            DataFileFormat resolved =
                    DataFileFormat.resolveExisting(table, config.getWriteOptions().getFileFormat());
            warnOnFormatDisagreement(key, table, resolved);
            return resolved;
        });
        return new TableHandle(id, table, format);
    }

    /** Discovery runs without write options and must also expose read-only formats. */
    public Table loadForDiscovery(TableIdentifier id) {
        try {
            return catalogHandle.catalog().loadTable(id);
        } catch (NoSuchTableException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_TABLE_NOT_FOUND,
                    "Target Iceberg table does not exist: " + id,
                    e);
        }
    }

    public TableHandle create(TableIdentifier id, TapTable tapTable, TableSettings settings) {
        ensureNamespaceExists(id.namespace());
        IcebergWriteOptions options = config.getWriteOptions();
        int targetVersion = settings.getFormatVersion();
        validateFormatVersionNumber(targetVersion);

        Schema schema = TapSchemaMapper.toIcebergSchema(tapTable, settings, options, targetVersion);
        PartitionSpec spec = TapSchemaMapper.toPartitionSpec(schema, settings, targetVersion);

        Map<String, String> props = new LinkedHashMap<>();
        props.put(TableProperties.FORMAT_VERSION, String.valueOf(targetVersion));
        props.put(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true");
        props.put(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "100");
        if (config.isObjectStorageWarehouse()) {
            props.put(TableProperties.OBJECT_STORE_ENABLED, "true");
        }
        if (IcebergConfig.CATALOG_HIVE.equals(config.getCatalogType())) {
            props.put(TableProperties.HIVE_LOCK_ENABLED, String.valueOf(config.isHiveLockEnabled()));
        }
        props.putAll(settings.getTableProperties());

        DataFileFormat format = DataFileFormat.resolveForCreate(options.getFileFormat(), props);
        String overriddenPropertyFormat =
                DataFileFormat.overriddenPropertyFormat(options.getFileFormat(), props);
        // Other engines pick the format from this property, so a created table must record it.
        props.put(TableProperties.DEFAULT_FILE_FORMAT, format.tablePropertyValue());

        Catalog.TableBuilder builder =
                catalogHandle
                        .catalog()
                        .buildTable(id, schema)
                        .withPartitionSpec(spec)
                        .withProperties(props);
        if (settings.getLocation() != null) {
            builder.withLocation(settings.getLocation());
        }

        try {
            Table created = builder.create();
            validateFormatVersion(created);
            if (log != null && overriddenPropertyFormat != null) {
                log.warn(
                        "event=iceberg_file_format_overridden table={} propertyFormat={} fileFormat={} "
                                + "message={}",
                        id,
                        overriddenPropertyFormat,
                        format.tablePropertyValue(),
                        "fileFormat takes precedence over write.format.default in tableProperties");
            }
            sessionFormats.put(id, format);
            warnOnDeleteFormat(id, created, format);
            return new TableHandle(id, created, format);
        } catch (AlreadyExistsException e) {
            return load(id);
        }
    }

    public boolean drop(TableIdentifier id, boolean purge) {
        boolean dropped = catalogHandle.catalog().dropTable(id, purge);
        sessionFormats.remove(id);
        return dropped;
    }

    private void warnOnFormatDisagreement(
            TableIdentifier id, Table table, DataFileFormat effectiveFormat) {
        if (log == null) {
            return;
        }
        DataFileFormat configured = config.getWriteOptions().getFileFormat();
        String raw = table.properties().get(TableProperties.DEFAULT_FILE_FORMAT);
        String declared = raw == null || raw.isBlank() ? "parquet" : raw.trim().toLowerCase(Locale.ROOT);
        if (configured != null && !configured.tablePropertyValue().equals(declared)) {
            log.warn(
                    "event=iceberg_file_format_mismatch table={} configuredFormat={} tableFormat={} "
                            + "message={}",
                    id,
                    configured.tablePropertyValue(),
                    declared,
                    "writing with the configured fileFormat; the table property is left unchanged");
        }
        warnOnDeleteFormat(id, table, effectiveFormat);
    }

    private void warnOnDeleteFormat(TableIdentifier id, Table table, DataFileFormat effectiveFormat) {
        String deleteFormat = table.properties().get(TableProperties.DELETE_DEFAULT_FILE_FORMAT);
        if (log != null && deleteFormat != null && !deleteFormat.isBlank()
                && !effectiveFormat.tablePropertyValue()
                        .equals(deleteFormat.trim().toLowerCase(Locale.ROOT))) {
            log.warn(
                    "event=iceberg_delete_format_ignored table={} deleteFormat={} fileFormat={} message={}",
                    id,
                    deleteFormat,
                    effectiveFormat.tablePropertyValue(),
                    "delete files are always written in the data file format");
        }
    }

    public List<TableIdentifier> listTables(Namespace namespace) {
        try {
            return catalogHandle.catalog().listTables(namespace);
        } catch (NoSuchNamespaceException e) {
            return Collections.emptyList();
        }
    }

    public int formatVersion(Table table) {
        int version = TableUtil.formatVersion(table);
        validateFormatVersionNumber(version);
        return version;
    }

    public static void validateFormatVersion(Table table) {
        int version = TableUtil.formatVersion(table);
        validateFormatVersionNumber(version);
    }

    public static void validateFormatVersionNumber(int version) {
        if (version < 1 || version > 3) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_FORMAT_VERSION_UNSUPPORTED,
                    "Unsupported Iceberg table format version: " + version + " (supported: 1, 2, 3)");
        }
    }

    private void ensureNamespaceExists(Namespace namespace) {
        SupportsNamespaces ns = catalogHandle.namespaces();
        if (ns != null && !ns.namespaceExists(namespace)) {
            try {
                ns.createNamespace(namespace);
            } catch (AlreadyExistsException ignored) {
                // Created concurrently by another writer
            }
        }
    }
}
