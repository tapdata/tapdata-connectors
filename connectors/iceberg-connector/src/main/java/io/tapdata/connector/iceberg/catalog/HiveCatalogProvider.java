package io.tapdata.connector.iceberg.catalog;

import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.ConfigProperties;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.hive.HiveCatalog;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Hive Metastore Catalog provider returning a {@link CatalogHandle} that wraps {@link HiveCatalog}
 * in {@code CachingCatalog} while retaining the raw {@code SupportsNamespaces} and {@code Closeable}
 * handles so Metastore Thrift clients close cleanly on {@code onStop}.
 */
public class HiveCatalogProvider implements CatalogProvider {

    private static final String PROP_HIVE_METASTORE_URIS = "hive.metastore.uris";

    @Override
    public String type() {
        return IcebergConfig.CATALOG_HIVE;
    }

    @Override
    public CatalogHandle create(CatalogConfig config) {
        if (config.getHiveMetastoreUris() == null || config.getHiveMetastoreUris().trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "hiveMetastoreUris is required for HiveCatalog");
        }
        try {
            Configuration hadoopConf = HadoopCatalogProvider.buildHadoopConfiguration(config);
            applyHiveSettings(hadoopConf, config);

            HiveCatalog rawCatalog = new HiveCatalog();
            rawCatalog.setConf(hadoopConf);

            Map<String, String> props = buildCatalogProperties(config);
            rawCatalog.initialize("tapdata-iceberg-hive", props);
            return CatalogHandle.wrap(rawCatalog);
        } catch (IcebergConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_UNAVAILABLE,
                    "Failed to initialize HiveCatalog ("
                            + config.getHiveMetastoreUris()
                            + "): "
                            + e.getMessage(),
                    e,
                    config.getSecretRedactor());
        }
    }

    @Override
    public void testConnection(CatalogConfig config) {
        try (CatalogHandle handle = create(config)) {
            handle.namespaces().listNamespaces();
        } catch (IcebergConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_UNAVAILABLE,
                    "HiveCatalog connection test failed ("
                            + config.getHiveMetastoreUris()
                            + "): "
                            + e.getMessage(),
                    e,
                    config.getSecretRedactor());
        }
    }

    /** Iceberg reads the lock switch from {@code iceberg.engine.hive.lock-enabled} in the Hadoop conf. */
    static void applyHiveSettings(Configuration hadoopConf, CatalogConfig config) {
        hadoopConf.set(PROP_HIVE_METASTORE_URIS, config.getHiveMetastoreUris());
        hadoopConf.setBoolean(ConfigProperties.LOCK_HIVE_ENABLED, config.isHiveLockEnabled());
    }

    public static Map<String, String> buildCatalogProperties(CatalogConfig config) {
        Map<String, String> props = new LinkedHashMap<>();
        props.put(CatalogProperties.URI, config.getHiveMetastoreUris());
        props.put(CatalogProperties.WAREHOUSE_LOCATION, config.getWarehouse());
        return props;
    }
}
