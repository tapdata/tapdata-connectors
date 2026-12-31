package io.tapdata.oceanbase.cdc;

import io.tapdata.data.ob.ReadLogPayload;
import io.tapdata.data.ob.Value;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OceanbaseReaderV2DdlTest {
    @Test
    void decodesAddedColumnsWithoutAnEngineSchemaRefreshAndRemovesDroppedColumn() {
        TapTable original = new TapTable("orders").add(new TapField("id", "BIGINT"));
        @SuppressWarnings("unchecked")
        KVReadOnlyMap<TapTable> tables = mock(KVReadOnlyMap.class);
        when(tables.get("orders")).thenReturn(original);
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "test") {
            @Override protected void initSource() { }
        };
        reader.init(List.of("orders"), tables, 0L, 100, null);
        TapNewFieldEvent add = new TapNewFieldEvent();
        add.setTableId("orders");
        add.field(new TapField("c_composite_a", "VARCHAR(64)"));
        add.field(new TapField("c_composite_b", "BIGINT UNSIGNED"));
        reader.applyDdlToCachedSchema(add);
        ReadLogPayload inserted = ReadLogPayload.newBuilder().setTbname("orders").setOpValue(3)
                .addAfter(Value.newBuilder().setColumnName("id").setValueString("1"))
                .addAfter(Value.newBuilder().setColumnName("c_composite_a").setValueString("marker"))
                .addAfter(Value.newBuilder().setColumnName("c_composite_b").setValueString("42")).build();
        Map<String, Object> row = ReflectionTestUtils.invokeMethod(reader, "getRecord", inserted, false);
        assertEquals("marker", row.get("c_composite_a"));
        assertEquals(new BigDecimal("42"), row.get("c_composite_b"));
        assertEquals(1, original.getNameFieldMap().size(), "reader must not depend on mutating the shared table map");

        TapDropFieldEvent drop = new TapDropFieldEvent().fieldName("c_composite_a");
        drop.setTableId("orders");
        reader.applyDdlToCachedSchema(drop);
        ReadLogPayload afterDrop = ReadLogPayload.newBuilder().setTbname("orders").setOpValue(3)
                .addAfter(Value.newBuilder().setColumnName("id").setValueString("2"))
                .addAfter(Value.newBuilder().setColumnName("c_composite_b").setValueString("43")).build();
        Map<String, Object> next = ReflectionTestUtils.invokeMethod(reader, "getRecord", afterDrop, false);
        assertFalse(next.containsKey("c_composite_a"));
        assertEquals(new BigDecimal("43"), next.get("c_composite_b"));
        assertThrows(IllegalStateException.class, () -> ReflectionTestUtils.invokeMethod(reader, "getRecord", inserted, false),
                "dropped column metadata must not be retained");
    }

    @Test
    void mixedAlterUpdatesDecodingBeforeFirstAndSubsequentRows() {
        TapTable original = new TapTable("orders").add(new TapField("payload", "bigint"));
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "test") {
            @Override protected void initSource() { }
        };
        reader.init(List.of("orders"), key -> original, 0L, 100, null);
        String sql = "ALTER TABLE db_test.orders\r\nADD COLUMN updated_at_ms bigint(20) NOT NULL DEFAULT 0,\r\n"
                + "MODIFY COLUMN payload varchar(128) NOT NULL;";
        ReadLogPayload ddl = ReadLogPayload.newBuilder().setOpValue(6).setDdl(sql).build();
        OceanbaseReaderV2.MessageEvent batch = ReflectionTestUtils.invokeMethod(reader, "emit", ddl);
        assertEquals(2, batch.getEvent().size());
        batch.getEvent().forEach(event -> {
            TapDDLEvent change = (TapDDLEvent) event;
            assertEquals(sql, change.getOriginDDL());
            reader.applyDdlToCachedSchema(change);
        });
        for (int i = 1; i <= 3; i++) {
            ReadLogPayload insert = ReadLogPayload.newBuilder().setTbname("orders").setOpValue(3)
                    .addAfter(Value.newBuilder().setColumnName("updated_at_ms").setValueString(String.valueOf(i)))
                    .addAfter(Value.newBuilder().setColumnName("payload").setValueString("row-" + i)).build();
            Map<String, Object> row = ReflectionTestUtils.invokeMethod(reader, "getRecord", insert, false);
            assertEquals(BigDecimal.valueOf(i), row.get("updated_at_ms"));
            assertEquals("row-" + i, row.get("payload"));
        }
    }
    @Test
    void defaultOnlyDdlKeepsColumnTypeAndSourceTime() {
        KVReadOnlyMap<TapTable> tables = mock(KVReadOnlyMap.class);
        when(tables.get("orders")).thenReturn(new TapTable("orders").add(new TapField("amount", "DECIMAL(10,2)")));
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "test") {
            @Override protected void initSource() { }
        };
        reader.init(List.of("orders"), tables, 0L, 100, null);
        for (String prefix : List.of("", "/* DBeaver */\n-- client\r\n# metadata\n")) {
            for (String clause : List.of("DROP DEFAULT", "SET DEFAULT 1.00", "SET DEFAULT 0", "SET DEFAULT 7")) {
                String sql = prefix + "ALTER TABLE db_test.`orders` ALTER COLUMN `amount` " + clause.replace("DEFAULT 7", "/* DROP */ DEFAULT 7") + ";";
                ReadLogPayload payload = ReadLogPayload.newBuilder().setOpValue(6).setDdl(sql).setTransactionTime(1798624822L).build();
                OceanbaseReaderV2.MessageEvent message = ReflectionTestUtils.invokeMethod(reader, "emit", payload);
                assertEquals(1, message.getEvent().size());
                TapAlterFieldAttributesEvent event = (TapAlterFieldAttributesEvent) message.getEvent().get(0);
                assertEquals("orders", event.getTableId());
                assertEquals("amount", event.getFieldName());
                assertEquals(sql, event.getOriginDDL());
                assertEquals(1798624822000L, event.getReferenceTime().longValue());
                assertEquals("DECIMAL(10,2)", event.getDataTypeChange().getAfter());
                assertNotNull(event.getDefaultChange());
                assertEquals(clause.startsWith("DROP") ? null : clause.substring("SET DEFAULT ".length()), event.getDefaultChange().getAfter());
            }
        }
    }

    @Test
    void preservesLiteralAndExecutableComments() {
        String sql = "ALTER TABLE orders ALTER COLUMN note SET DEFAULT '/* text */';";
        assertEquals(sql, OceanbaseReaderV2.ddlForParsing("/* client */ " + sql));
        for (String input : List.of("/*! ALTER TABLE orders ADD id INT */", "/* unterminated ", "--no-space ")) {
            assertEquals(input.trim(), OceanbaseReaderV2.ddlForParsing(input));
        }
    }

    @Test
    void dbeaverCommentDoesNotHideAddColumn() {
        String table = "oms_express_detail";
        KVReadOnlyMap<TapTable> tables = mock(KVReadOnlyMap.class);
        when(tables.get(table)).thenReturn(new TapTable(table).add(new TapField("id", "INT")));
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "test") {
            @Override protected void initSource() { }
        };
        reader.init(List.of(table), tables, 0L, 100, null);
        String sql = "/* ApplicationName=DBeaver 26.0.0 - SQLEditor <Script-34.sql> */\n"
                + "ALTER TABLE db_test.oms_express_detail\nADD COLUMN TEST_DDL INT;";
        ReadLogPayload payload = ReadLogPayload.newBuilder().setOpValue(6).setDdl(sql).build();
        OceanbaseReaderV2.MessageEvent message = ReflectionTestUtils.invokeMethod(reader, "emit", payload);
        assertEquals(1, message.getEvent().size());
        TapNewFieldEvent event = (TapNewFieldEvent) message.getEvent().get(0);
        assertEquals(table, event.getTableId());
        assertEquals(sql, event.getOriginDDL());
        assertEquals("TEST_DDL", event.getNewFields().iterator().next().getName());
    }
}
