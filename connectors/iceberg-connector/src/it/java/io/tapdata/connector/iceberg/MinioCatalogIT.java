package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.catalog.CatalogConfig;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.catalog.HadoopCatalogProvider;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * T057 (US5): MinIO / S3A HadoopCatalog integration test.
 *
 * <p>Requires {@code ICEBERG_IT_MINIO_ENDPOINT}, {@code ICEBERG_IT_MINIO_BUCKET},
 * {@code ICEBERG_IT_MINIO_ACCESS_KEY}, and {@code ICEBERG_IT_MINIO_SECRET_KEY}.
 */
public class MinioCatalogIT {

    @Test
    void createsTableWithObjectStorageEnabledAndWritesToMinio() throws Exception {
        String endpoint = System.getenv("ICEBERG_IT_MINIO_ENDPOINT");
        String bucket = System.getenv("ICEBERG_IT_MINIO_BUCKET");
        String accessKey = System.getenv("ICEBERG_IT_MINIO_ACCESS_KEY");
        String secretKey = System.getenv("ICEBERG_IT_MINIO_SECRET_KEY");
        Assumptions.assumeTrue(
                endpoint != null && bucket != null && accessKey != null && secretKey != null,
                "Skipping MinIO IT: set ICEBERG_IT_MINIO_* environment variables");

        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", "s3a://" + bucket + "/iceberg-it-" + System.currentTimeMillis());
        conn.put("namespace", "it_db");
        conn.put("endpoint", endpoint);
        conn.put("accessKey", accessKey);
        conn.put("secretKey", secretKey);
        conn.put("region", "us-east-1");

        IcebergConfig config = IcebergConfig.fromMaps(conn, Collections.emptyMap(), Collections.emptyMap());
        HadoopCatalogProvider provider = new HadoopCatalogProvider();
        provider.testConnection(CatalogConfig.from(config));

        try (CatalogHandle handle = provider.create(CatalogConfig.from(config))) {
            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user = store.commitUser();
            IcebergService service =
                    new IcebergService(
                            config,
                            handle,
                            store,
                            new TableCommitter(new CommitPlanner(user), user),
                            new MicroBatchCoordinator(10, 10000L),
                            o -> {},
                            null);

            TapTable tapTable = TestFixtures.simpleTapTable("minio_orders");
            service.createTable(null, new TapCreateTableEvent().table(tapTable));
            service.writeRecords(
                    null,
                    List.of(TestFixtures.initialInsert("minio_orders", Map.of("id", 1L, "name", "s3"))),
                    tapTable);
            service.afterInitialSync(null, tapTable);

            Table table = handle.catalog().loadTable(TableIdentifier.of("it_db", "minio_orders"));
            assertEquals("true", table.properties().get(TableProperties.OBJECT_STORE_ENABLED));
            assertEquals(1, TestFixtures.readAllRows(table).size());
            service.stop();
        }
    }
}
