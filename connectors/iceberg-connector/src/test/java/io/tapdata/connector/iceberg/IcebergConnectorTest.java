package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.entity.codec.FromTapValueCodec;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.entity.schema.value.TapYearValue;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class IcebergConnectorTest {
    @Test
    void temporalCodecsUseTransformedValuesAndPreserveTypeMappings() {
        TapCodecsRegistry registry = TapCodecsRegistry.create();
        String previous = registry.getDataTypeByTapType(TapDateTime.class);
        new IcebergConnector().registerCapabilities(new ConnectorFunctions(), registry);
        assertEquals(previous, registry.getDataTypeByTapType(TapDateTime.class));
        DateTime current = new DateTime(LocalDateTime.of(2026, 6, 1, 12, 0));
        checkCodec(registry.getCustomFromTapValueCodec(TapYearValue.class),
                new TapYearValue(current), 1999, 2026);
        checkCodec(registry.getCustomFromTapValueCodec(TapDateValue.class),
                new TapDateValue(current), java.sql.Date.valueOf("1999-01-01"), current);
        checkCodec(registry.getCustomFromTapValueCodec(TapTimeValue.class),
                new TapTimeValue(current), java.sql.Time.valueOf("01:02:03"), current);
        checkCodec(registry.getCustomFromTapValueCodec(TapDateTimeValue.class),
                new TapDateTimeValue(current), java.sql.Timestamp.valueOf("1999-01-01 01:02:03"), current);
    }

    private static <T extends TapValue<DateTime, ?>> void checkCodec(
            FromTapValueCodec<T> codec, T value, Object origin, Object expected) {
        value.setOriginValue(origin);
        assertEquals(expected, codec.fromTapValue(value));
        value.setValue(new DateTime("0000-00-00", DateTime.DATE_TYPE));
        assertNull(codec.fromTapValue(value));
        value.setValue(null);
        assertNull(codec.fromTapValue(value));
    }

    @Test
    void discoversMixedNamespaceWithoutNodeConfigInRequestedBatches(@TempDir Path dir) throws Throwable {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(dir, "db")) {
            for (String format : List.of("parquet", "avro", "orc")) {
                TestFixtures.createTableWithVersion(handle, "db", format,
                        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                        PartitionSpec.unpartitioned(), 2, Map.of(TableProperties.DEFAULT_FILE_FORMAT, format));
            }
        }
        DataMap config = new DataMap();
        config.put("warehouse", dir.toUri().toString());
        config.put("namespace", "db");
        TapConnectionContext context = new TapConnectionContext(null, config, null, null);
        IcebergConnector connector = new IcebergConnector();
        connector.onStart(context);
        try {
            List<List<TapTable>> batches = new ArrayList<>();
            connector.discoverSchema(context, null, 2, batches::add);
            assertEquals(List.of(2, 1), batches.stream().map(List::size).toList());
            assertEquals(List.of("avro", "orc", "parquet"),
                    batches.stream().flatMap(List::stream).map(TapTable::getName).sorted().toList());
            batches.clear();
            connector.discoverSchema(context, List.of("orc", "avro"), 0, batches::add);
            assertEquals(List.of(2), batches.stream().map(List::size).toList());
        } finally {
            connector.onStop(context);
        }
    }

    @Test
    void webTableSettingsOverrideEmptyNodeFieldsAndInheritProperties() {
        IcebergConfig config = IcebergConfig.fromMaps(Map.of("warehouse", "file:///tmp/wh"),
                Map.of("primaryKeys", List.of(), "location", "", "partitionSpec", List.of(),
                        "tableProperties", List.of(Map.of("propKey", "a", "propValue", "1"))),
                Map.of("orders", Map.of("primaryKeys", List.of("id"), "location", "file:///tmp/orders",
                        "partitionSpec", List.of(Map.of("column", "id", "transform", "bucket(16)")),
                        "tableProperties", List.of(Map.of("propKey", "b", "propValue", "2")),
                        "defaultFormatVersion", 3),
                        "legacy", Map.of("formatVersion", 1, "defaultFormatVersion", 2)));
        TableSettings orders = config.tableSettingsFor("orders");
        assertEquals(List.of("id"), orders.getPrimaryKeys());
        assertEquals(16, orders.getPartitionSpecs().get(0).getTransformArg());
        assertEquals("file:///tmp/orders", orders.getLocation());
        assertEquals(Map.of("a", "1", "b", "2"), orders.getTableProperties());
        assertEquals(3, orders.getFormatVersion());
        assertEquals(1, config.tableSettingsFor("legacy").getFormatVersion());
        assertNull(config.tableSettingsFor("other").getLocation());
    }
}
