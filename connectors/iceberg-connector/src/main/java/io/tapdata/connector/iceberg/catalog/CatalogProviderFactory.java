package io.tapdata.connector.iceberg.catalog;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Factory for {@link CatalogProvider} implementations.
 */
public final class CatalogProviderFactory {

    private static final Map<String, Supplier<CatalogProvider>> REGISTRY = new ConcurrentHashMap<>();

    static {
        register("hadoop", HadoopCatalogProvider::new);
        register("hive", HiveCatalogProvider::new);
    }

    private CatalogProviderFactory() {}

    public static void register(String type, Supplier<CatalogProvider> supplier) {
        REGISTRY.put(type.trim().toLowerCase(Locale.ROOT), supplier);
    }

    public static CatalogProvider create(String catalogType) {
        if (catalogType == null || catalogType.trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_TYPE_UNSUPPORTED,
                    "Catalog type cannot be blank");
        }
        String key = catalogType.trim().toLowerCase(Locale.ROOT);
        Supplier<CatalogProvider> supplier = REGISTRY.get(key);
        if (supplier == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_TYPE_UNSUPPORTED,
                    "Unsupported catalogType: " + catalogType);
        }
        return supplier.get();
    }
}
