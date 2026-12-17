package io.tapdata.connector.iceberg.table;

import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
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

/**
 * Resolves, creates, drops, and validates format versions for Iceberg target tables.
 */
public class TableResolver {

    private final CatalogHandle catalogHandle;
    private final IcebergConfig config;

    public TableResolver(CatalogHandle catalogHandle, IcebergConfig config) {
        this.catalogHandle = Objects.requireNonNull(catalogHandle, "catalogHandle");
        this.config = Objects.requireNonNull(config, "config");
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
        try {
            Table table = catalogHandle.catalog().loadTable(id);
            validateFormatVersion(table);
            return new TableHandle(id, table);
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
            return new TableHandle(id, created);
        } catch (AlreadyExistsException e) {
            return load(id);
        }
    }

    public boolean drop(TableIdentifier id, boolean purge) {
        return catalogHandle.catalog().dropTable(id, purge);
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
