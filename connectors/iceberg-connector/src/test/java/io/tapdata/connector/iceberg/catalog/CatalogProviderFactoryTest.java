package io.tapdata.connector.iceberg.catalog;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import org.apache.iceberg.catalog.Namespace;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CatalogProviderFactoryTest {

    @Test
    void createsHadoopCatalogHandleSupportsNamespacesAndClosesCleanly(@TempDir Path tempDir)
            throws Exception {
        CatalogProvider provider = CatalogProviderFactory.create("hadoop");
        assertEquals("hadoop", provider.type());

        CatalogConfig config =
                new CatalogConfig(
                        "hadoop",
                        tempDir.toUri().toString(),
                        "test_db",
                        null,
                        true,
                        null,
                        null,
                        null,
                        null,
                        false,
                        SecretRedactor.empty());

        provider.testConnection(config);

        try (CatalogHandle handle = provider.create(config)) {
            assertNotNull(handle.catalog());
            assertNotNull(handle.namespaces());
            Namespace ns = Namespace.of("test_db");
            handle.namespaces().createNamespace(ns);
            assertTrue(handle.namespaces().namespaceExists(ns));
        }
    }

    @Test
    void rejectsUnknownCatalogType() {
        IcebergConnectorException ex =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> CatalogProviderFactory.create("glue"));
        assertEquals(IcebergErrorCode.ICEBERG_CATALOG_TYPE_UNSUPPORTED, ex.getErrorCode());
    }

    @Test
    void reportsCatalogUnavailableWhenWarehouseSchemeInvalid() {
        CatalogProvider provider = CatalogProviderFactory.create("hadoop");
        CatalogConfig badConfig =
                new CatalogConfig(
                        "hadoop",
                        "unsupportedscheme://invalid-host:9999/warehouse",
                        "default",
                        null,
                        true,
                        null,
                        null,
                        null,
                        null,
                        false,
                        SecretRedactor.empty());

        IcebergConnectorException ex =
                assertThrows(
                        IcebergConnectorException.class, () -> provider.testConnection(badConfig));
        assertEquals(IcebergErrorCode.ICEBERG_CATALOG_UNAVAILABLE, ex.getErrorCode());
    }
}
