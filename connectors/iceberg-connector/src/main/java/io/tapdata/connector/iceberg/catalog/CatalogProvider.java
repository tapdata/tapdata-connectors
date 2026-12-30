package io.tapdata.connector.iceberg.catalog;

/**
 * Pluggable Iceberg catalog provider abstraction (FR-019, Spec §4.3 & §10.1).
 */
public interface CatalogProvider {

    String type();

    CatalogHandle create(CatalogConfig config);

    void testConnection(CatalogConfig config);
}
