package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.catalog.CatalogConfig;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.catalog.HiveCatalogProvider;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * T058 (US5): Hive Metastore Catalog integration test.
 *
 * <p>Requires {@code ICEBERG_IT_HIVE_URIS} and {@code ICEBERG_IT_HIVE_WAREHOUSE}.
 */
public class HiveCatalogIT {

    @Test
    void createsWritesAndDropsTableInHiveMetastore() throws Exception {
        String uris = System.getenv("ICEBERG_IT_HIVE_URIS");
        String warehouse = System.getenv("ICEBERG_IT_HIVE_WAREHOUSE");
        Assumptions.assumeTrue(
                uris != null && warehouse != null,
                "Skipping HiveCatalog IT: set ICEBERG_IT_HIVE_URIS and ICEBERG_IT_HIVE_WAREHOUSE");

        String ns = "iceberg_it_" + System.currentTimeMillis();
        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hive");
        conn.put("hiveMetastoreUris", uris);
        conn.put("warehouse", warehouse);
        conn.put("namespace", ns);
        conn.put("hiveLockEnabled", true);

        IcebergConfig config = IcebergConfig.fromMaps(conn, Collections.emptyMap(), Collections.emptyMap());
        HiveCatalogProvider provider = new HiveCatalogProvider();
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

            TapTable tapTable = TestFixtures.simpleTapTable("hive_orders");
            service.createTable(null, new TapCreateTableEvent().table(tapTable));
            service.writeRecords(
                    null,
                    List.of(TestFixtures.initialInsert("hive_orders", Map.of("id", 1L, "name", "hms"))),
                    tapTable);
            service.afterInitialSync(null, tapTable);

            TableIdentifier id = TableIdentifier.of(ns, "hive_orders");
            Table table = handle.catalog().loadTable(id);
            assertEquals(1, TestFixtures.readAllRows(table).size());

            TapDropTableEvent drop = new TapDropTableEvent();
            drop.setTableId("hive_orders");
            service.dropTable(null, drop);
            assertFalse(handle.catalog().tableExists(id));
            service.stop();
        }
    }
}
