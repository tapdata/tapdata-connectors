package io.tapdata.connector.iceberg.catalog;

import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.hadoop.HadoopCatalog;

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
            handle.namespaces().listNamespaces();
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

    public static Configuration buildHadoopConfiguration(CatalogConfig config) {
        Configuration conf = new Configuration();
        String warehouse = config.getWarehouse();
        String lower = warehouse == null ? "" : warehouse.toLowerCase(Locale.ROOT);
        if (lower.startsWith("s3a://") || lower.startsWith("s3://") || lower.startsWith("s3n://")) {
            conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            conf.setBoolean("fs.s3a.path.style.access", true);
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
        } else if (lower.startsWith("oss://")) {
            if (config.getAccessKey() != null && !config.getAccessKey().isEmpty()) {
                conf.set("fs.oss.accessKeyId", config.getAccessKey());
            }
            if (config.getSecretKey() != null && !config.getSecretKey().isEmpty()) {
                conf.set("fs.oss.accessKeySecret", config.getSecretKey());
            }
            if (config.getEndpoint() != null && !config.getEndpoint().isEmpty()) {
                conf.set("fs.oss.endpoint", config.getEndpoint());
            }
        } else if (lower.startsWith("cosn://")) {
            if (config.getAccessKey() != null && !config.getAccessKey().isEmpty()) {
                conf.set("fs.cosn.userinfo.secretId", config.getAccessKey());
            }
            if (config.getSecretKey() != null && !config.getSecretKey().isEmpty()) {
                conf.set("fs.cosn.userinfo.secretKey", config.getSecretKey());
            }
            if (config.getRegion() != null && !config.getRegion().isEmpty()) {
                conf.set("fs.cosn.bucket.region", config.getRegion());
            }
        }
        return conf;
    }
}
