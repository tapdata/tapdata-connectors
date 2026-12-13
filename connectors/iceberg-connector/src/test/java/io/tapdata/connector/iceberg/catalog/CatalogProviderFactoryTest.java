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

    @Test
    void registersHiveProviderConfiguresS3AndChecksJavaVersion() {
        CatalogProvider hive = CatalogProviderFactory.create("hive");
        assertEquals("hive", hive.type());

        CatalogConfig s3Cfg =
                new CatalogConfig(
                        "hadoop",
                        "s3a://my-bucket/wh",
                        "db",
                        null,
                        true,
                        "AKIA_TEST",
                        "SUPER_SECRET_KEY",
                        "http://127.0.0.1:9000",
                        "us-east-1",
                        true,
                        new SecretRedactor(java.util.List.of("AKIA_TEST", "SUPER_SECRET_KEY")));
        org.apache.hadoop.conf.Configuration conf = HadoopCatalogProvider.buildHadoopConfiguration(s3Cfg);
        assertEquals("org.apache.hadoop.fs.s3a.S3AFileSystem", conf.get("fs.s3a.impl"));
        assertEquals("AKIA_TEST", conf.get("fs.s3a.access.key"));
        assertEquals("SUPER_SECRET_KEY", conf.get("fs.s3a.secret.key"));
        assertEquals("http://127.0.0.1:9000", conf.get("fs.s3a.endpoint"));
        assertEquals("us-east-1", conf.get("fs.s3a.endpoint.region"));

        CatalogConfig hiveCfg =
                new CatalogConfig(
                        "hive",
                        "file:///tmp/wh",
                        "db",
                        "thrift://localhost:9083",
                        false,
                        null,
                        null,
                        null,
                        null,
                        false,
                        SecretRedactor.empty());
        java.util.Map<String, String> hiveProps = HiveCatalogProvider.buildCatalogProperties(hiveCfg);
        assertEquals("thrift://localhost:9083", hiveProps.get("uri"));
        assertEquals("false", hiveProps.get(HiveCatalogProvider.PROP_HIVE_LOCK_ENABLED));

        IcebergConnectorException javaEx =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> io.tapdata.connector.iceberg.config.IcebergConfig.checkJavaVersion(11));
        assertEquals(IcebergErrorCode.ICEBERG_JAVA_VERSION_UNSUPPORTED, javaEx.getErrorCode());
    }

    @Test
    void connectionTestReportsJavaConfigAndCatalogItems(@TempDir Path tempDir) throws Exception {
        io.tapdata.entity.utils.DataMap connCfg = new io.tapdata.entity.utils.DataMap();
        connCfg.put("catalogType", "hadoop");
        connCfg.put("warehouse", tempDir.toUri().toString());
        connCfg.put("namespace", "test_db");

        io.tapdata.pdk.apis.context.TapConnectionContext ctx =
                new io.tapdata.pdk.apis.context.TapConnectionContext(
                        null, connCfg, new io.tapdata.entity.utils.DataMap(), null);
        io.tapdata.connector.iceberg.service.IcebergService svc =
                new io.tapdata.connector.iceberg.service.IcebergService(ctx);

        java.util.List<io.tapdata.pdk.apis.entity.TestItem> items = new java.util.ArrayList<>();
        svc.connectionTest(items::add);
        assertEquals(3, items.size());
        assertTrue(items.stream().allMatch(i -> i.getResult() == io.tapdata.pdk.apis.entity.TestItem.RESULT_SUCCESSFULLY));

        io.tapdata.entity.utils.DataMap badCfg = new io.tapdata.entity.utils.DataMap();
        badCfg.put("catalogType", "rest");
        badCfg.put("warehouse", tempDir.toUri().toString());
        io.tapdata.pdk.apis.context.TapConnectionContext badCtx =
                new io.tapdata.pdk.apis.context.TapConnectionContext(
                        null, badCfg, new io.tapdata.entity.utils.DataMap(), null);
        io.tapdata.connector.iceberg.service.IcebergService badSvc =
                new io.tapdata.connector.iceberg.service.IcebergService(badCtx);
        java.util.List<io.tapdata.pdk.apis.entity.TestItem> badItems = new java.util.ArrayList<>();
        IcebergConnectorException ex =
                assertThrows(IcebergConnectorException.class, () -> badSvc.connectionTest(badItems::add));
        assertEquals(IcebergErrorCode.ICEBERG_CATALOG_TYPE_UNSUPPORTED, ex.getErrorCode());
        assertEquals(2, badItems.size());
        assertEquals(io.tapdata.pdk.apis.entity.TestItem.RESULT_FAILED, badItems.get(1).getResult());
    }
}
