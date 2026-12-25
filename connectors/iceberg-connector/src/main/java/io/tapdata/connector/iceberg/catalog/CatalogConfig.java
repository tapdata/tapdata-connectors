package io.tapdata.connector.iceberg.catalog;

import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.exception.SecretRedactor;

/**
 * Immutable catalog connection configuration passed to {@link CatalogProvider}.
 */
public final class CatalogConfig {

    private final String catalogType;
    private final String warehouse;
    private final String namespace;
    private final String hiveMetastoreUris;
    private final boolean hiveLockEnabled;
    private final String accessKey;
    private final String secretKey;
    private final String endpoint;
    private final String region;
    private final boolean pathStyleAccess;
    private final boolean objectStorageWarehouse;
    private final SecretRedactor secretRedactor;

    public CatalogConfig(
            String catalogType,
            String warehouse,
            String namespace,
            String hiveMetastoreUris,
            boolean hiveLockEnabled,
            String accessKey,
            String secretKey,
            String endpoint,
            String region,
            boolean pathStyleAccess,
            boolean objectStorageWarehouse,
            SecretRedactor secretRedactor) {
        this.catalogType = catalogType;
        this.warehouse = warehouse;
        this.namespace = namespace;
        this.hiveMetastoreUris = hiveMetastoreUris;
        this.hiveLockEnabled = hiveLockEnabled;
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.endpoint = endpoint;
        this.region = region;
        this.pathStyleAccess = pathStyleAccess;
        this.objectStorageWarehouse = objectStorageWarehouse;
        this.secretRedactor = secretRedactor == null ? SecretRedactor.empty() : secretRedactor;
    }

    public static CatalogConfig from(IcebergConfig config) {
        return new CatalogConfig(
                config.getCatalogType(),
                config.getWarehouse(),
                config.getNamespace(),
                config.getHiveMetastoreUris(),
                config.isHiveLockEnabled(),
                config.getAccessKey(),
                config.getSecretKey(),
                config.getEndpoint(),
                config.getRegion(),
                config.isPathStyleAccess(),
                config.isObjectStorageWarehouse(),
                config.getSecretRedactor());
    }

    public String getCatalogType() {
        return catalogType;
    }

    public String getWarehouse() {
        return warehouse;
    }

    public String getNamespace() {
        return namespace;
    }

    public String getHiveMetastoreUris() {
        return hiveMetastoreUris;
    }

    public boolean isHiveLockEnabled() {
        return hiveLockEnabled;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public String getSecretKey() {
        return secretKey;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public String getRegion() {
        return region;
    }

    public boolean isPathStyleAccess() {
        return pathStyleAccess;
    }

    public boolean isObjectStorageWarehouse() {
        return objectStorageWarehouse;
    }

    public SecretRedactor getSecretRedactor() {
        return secretRedactor;
    }
}
