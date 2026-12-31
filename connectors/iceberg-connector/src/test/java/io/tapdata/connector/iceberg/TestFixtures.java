package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.cache.Entry;
import io.tapdata.entity.utils.cache.Iterator;
import io.tapdata.entity.utils.cache.KVMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Shared unit-test helpers using Iceberg's {@link InMemoryCatalog} and local temp directories.
 */
public final class TestFixtures {

    private TestFixtures() {}

    /**
     * File format of every table a fixture creates. The unit test suite runs once per format: the
     * second pass sets {@code -Dtapdata.iceberg.test.fileFormat=orc} (see the surefire execution
     * in pom.xml), so the same read-back tests cover Parquet and ORC.
     */
    public static final String TEST_FILE_FORMAT =
            System.getProperty("tapdata.iceberg.test.fileFormat", "parquet");
    public static final String DATA_FILE_EXTENSION = "." + TEST_FILE_FORMAT;

    public static final class MemoryKVMap implements KVMap<Object> {
        private final Map<String, Object> delegate = new LinkedHashMap<>();

        @Override
        public void init(String mapKey, Class<Object> valueClass) {}

        @Override
        public synchronized void put(String key, Object o) {
            delegate.put(key, o);
        }

        @Override
        public synchronized Object putIfAbsent(String key, Object o) {
            return delegate.putIfAbsent(key, o);
        }

        @Override
        public synchronized Object remove(String key) {
            return delegate.remove(key);
        }

        @Override
        public synchronized void clear() {
            delegate.clear();
        }

        @Override
        public synchronized void reset() {
            delegate.clear();
        }

        @Override
        public synchronized Object get(String key) {
            return delegate.get(key);
        }

        @Override
        public Iterator<Entry<Object>> iterator() {
            return null;
        }
    }

    public static CatalogHandle newInMemoryCatalog(Path warehouseDir, String namespace) {
        InMemoryCatalog raw = new InMemoryCatalog();
        raw.initialize(
                "test-in-memory",
                Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouseDir.toUri().toString()));
        Namespace ns = Namespace.of(namespace);
        if (!raw.namespaceExists(ns)) {
            raw.createNamespace(ns);
        }
        return CatalogHandle.wrap(raw);
    }

    public static CatalogHandle newLocalHadoopCatalog(Path warehouseDir, String namespace) {
        io.tapdata.connector.iceberg.catalog.CatalogConfig cc =
                new io.tapdata.connector.iceberg.catalog.CatalogConfig(
                        "hadoop",
                        warehouseDir.toUri().toString(),
                        namespace,
                        null,
                        true,
                        null,
                        null,
                        null,
                        null,
                        true,
                        false,
                        io.tapdata.connector.iceberg.exception.SecretRedactor.empty());
        CatalogHandle handle =
                new io.tapdata.connector.iceberg.catalog.HadoopCatalogProvider().create(cc);
        Namespace ns = Namespace.of(namespace);
        if (!handle.namespaces().namespaceExists(ns)) {
            handle.namespaces().createNamespace(ns);
        }
        return handle;
    }

    public static IcebergConfig newTestConfig(
            Path warehouseDir, String namespace, int microBatchMaxRecords, int commitIntervalMs) {
        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", warehouseDir.toUri().toString());
        conn.put("namespace", namespace);
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("microBatchMaxRecords", microBatchMaxRecords);
        node.put("commitIntervalMs", commitIntervalMs);
        node.put("commitTimeoutMs", 30000);
        node.put("stopTimeoutSeconds", 30);
        return IcebergConfig.fromMaps(conn, node, Collections.emptyMap());
    }

    public static TapTable simpleTapTable(String name) {
        TapTable table = new TapTable(name, name);
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        TapField id = new TapField("id", "BIGINT").isPrimaryKey(true);
        id.setPrimaryKeyPos(1);
        id.setTapType(new TapNumber().bit(64));
        TapField val = new TapField("name", "VARCHAR");
        val.setTapType(new TapString());
        fields.put("id", id);
        fields.put("name", val);
        table.setNameFieldMap(fields);
        return table;
    }

    public static TapTable datePartitionedTapTable(String name) {
        TapTable table = new TapTable(name, name);
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        TapField id = new TapField("id", "BIGINT").isPrimaryKey(true);
        id.setPrimaryKeyPos(1);
        id.setTapType(new TapNumber().bit(64));
        TapField dt = new TapField("dt", "DATE").isPrimaryKey(true);
        dt.setPrimaryKeyPos(2);
        dt.setTapType(new TapDate());
        TapField val = new TapField("name", "VARCHAR");
        val.setTapType(new TapString());
        fields.put("id", id);
        fields.put("dt", dt);
        fields.put("name", val);
        table.setNameFieldMap(fields);
        return table;
    }

    public static Table createTableWithVersion(
            CatalogHandle handle,
            String namespace,
            String name,
            Schema schema,
            PartitionSpec spec,
            int formatVersion,
            Map<String, String> extraProps) {
        Map<String, String> props = new LinkedHashMap<>();
        props.put(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
        props.put(TableProperties.DEFAULT_FILE_FORMAT, TEST_FILE_FORMAT);
        if (extraProps != null) {
            props.putAll(extraProps);
        }
        return handle.catalog()
                .buildTable(TableIdentifier.of(Namespace.of(namespace), name), schema)
                .withPartitionSpec(spec)
                .withProperties(props)
                .create();
    }

    public static TapInsertRecordEvent initialInsert(String tableName, Map<String, Object> after) {
        TapInsertRecordEvent ev = TapInsertRecordEvent.create().table(tableName).after(after);
        ev.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
        return ev;
    }

    public static TapInsertRecordEvent cdcInsert(
            String tableName, Map<String, Object> after, String lane, String offset, long ts) {
        TapInsertRecordEvent ev = TapInsertRecordEvent.create().table(tableName).after(after);
        attachCdcInfo(ev, lane, offset, ts);
        return ev;
    }

    public static TapUpdateRecordEvent cdcUpdate(
            String tableName,
            Map<String, Object> before,
            Map<String, Object> after,
            String lane,
            String offset,
            long ts) {
        TapUpdateRecordEvent ev =
                TapUpdateRecordEvent.create().table(tableName).before(before).after(after);
        attachCdcInfo(ev, lane, offset, ts);
        return ev;
    }

    public static TapDeleteRecordEvent cdcDelete(
            String tableName, Map<String, Object> before, String lane, String offset, long ts) {
        TapDeleteRecordEvent ev = TapDeleteRecordEvent.create().table(tableName).before(before);
        attachCdcInfo(ev, lane, offset, ts);
        return ev;
    }

    private static void attachCdcInfo(TapRecordEvent ev, String lane, String offset, long ts) {
        ev.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        ev.addInfo(TapCallbackOffset.KEY_NODE_IDS, List.of(lane));
        if (offset != null) {
            ev.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, offset);
            ev.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, ts);
        }
    }

    public static List<Record> readAllRows(Table table) throws IOException {
        table.refresh();
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> iterable = IcebergGenerics.read(table).build()) {
            for (Record r : iterable) {
                rows.add(r);
            }
        }
        return rows;
    }
}
