package io.tapdata.connector.iceberg.catalog;

import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.hadoop.HadoopCatalog;

import java.io.IOException;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Hadoop Catalog provider supporting local FS, HDFS, and S3-compatible object storage (single-writer).
 */
public class HadoopCatalogProvider implements CatalogProvider {

    @Override
    public String type() {
        return IcebergConfig.CATALOG_HADOOP;
    }

    @Override
    public CatalogHandle create(CatalogConfig config) {
        try {
            Configuration hadoopConf = buildHadoopConfiguration(config);
            HadoopCatalog rawCatalog = new HadoopCatalog();
            rawCatalog.setConf(hadoopConf);

            Map<String, String> props = new LinkedHashMap<>();
            props.put(CatalogProperties.WAREHOUSE_LOCATION, config.getWarehouse());
            rawCatalog.initialize("tapdata-iceberg-hadoop", props);
            return CatalogHandle.wrap(rawCatalog);
        } catch (IcebergConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_UNAVAILABLE,
                    "Failed to initialize HadoopCatalog for warehouse '"
                            + config.getWarehouse()
                            + "': "
                            + e.getMessage(),
                    e,
                    config.getSecretRedactor());
        }
    }

    @Override
    public void testConnection(CatalogConfig config) {
        try (CatalogHandle handle = create(config)) {
            try {
                handle.namespaces().listNamespaces();
            } catch (NoSuchNamespaceException emptyWarehouse) {
                // An object-store prefix that has never been written to does not exist yet; the
                // connection is still valid as long as the storage root itself is reachable.
                requireStorageRootAccessible(config);
            }
        } catch (IcebergConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_UNAVAILABLE,
                    "HadoopCatalog connection test failed for warehouse '"
                            + config.getWarehouse()
                            + "': "
                            + e.getMessage(),
                    e,
                    config.getSecretRedactor());
        }
    }

    private static void requireStorageRootAccessible(CatalogConfig config) throws IOException {
        Path warehouse = new Path(config.getWarehouse());
        URI warehouseUri = warehouse.toUri();
        Path storageRoot =
                warehouseUri.getAuthority() == null
                        ? warehouse
                        : new Path(warehouseUri.getScheme() + "://" + warehouseUri.getAuthority() + "/");
        try (FileSystem fs = FileSystem.newInstance(storageRoot.toUri(), buildHadoopConfiguration(config))) {
            fs.getFileStatus(storageRoot);
        }
    }

    public static Configuration buildHadoopConfiguration(CatalogConfig config) {
        Configuration conf = new Configuration();
        String warehouse = config.getWarehouse();
        String lower = warehouse == null ? "" : warehouse.toLowerCase(Locale.ROOT);
        if (lower.startsWith("s3a://")) {
            // Hadoop's shared cache key ignores endpoint and credentials.
            conf.setBoolean("fs.s3a.impl.disable.cache", true);
            conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            conf.setBoolean("fs.s3a.path.style.access", config.isPathStyleAccess());
            if (config.getAccessKey() != null && !config.getAccessKey().isEmpty()) {
                conf.set("fs.s3a.access.key", config.getAccessKey());
            }
            if (config.getSecretKey() != null && !config.getSecretKey().isEmpty()) {
                conf.set("fs.s3a.secret.key", config.getSecretKey());
            }
            if (config.getEndpoint() != null && !config.getEndpoint().isEmpty()) {
                conf.set("fs.s3a.endpoint", config.getEndpoint());
            }
            if (config.getRegion() != null && !config.getRegion().isEmpty()) {
                conf.set("fs.s3a.endpoint.region", config.getRegion());
            }
        }
        return conf;
    }
}
