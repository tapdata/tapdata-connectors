package io.tapdata.oceanbase.cdc;

import io.tapdata.data.ob.ReadLogPayload;
import io.tapdata.data.ob.Value;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OceanbaseCommentedDdlIT {
    private ReadLogPayload ddl(String sql) {
        return ReadLogPayload.newBuilder().setOpValue(6).setDdl(sql).setTransactionTime(1798624822L).build();
    }

    @Test
    void orderedReaderDeliversDbeaverAddDefaultsAndNewColumnValue() throws Throwable {
        String table = "oms_express_detail";
        String add = "/* ApplicationName=DBeaver 26.0.0 - SQLEditor <Script-34.sql> */\n"
                + "ALTER TABLE db_test.oms_express_detail\nADD COLUMN TEST_DDL INT;";
        String alter = "ALTER/* client */TABLE db_test.oms_express_detail ALTER COLUMN TEST_DDL ";
        Iterator<ReadLogPayload> input = List.of(ddl(add), ddl(alter + "SET /* DROP */ DEFAULT 7;"),
                ddl(alter + "DROP /* SET */ DEFAULT;"),
                ReadLogPayload.newBuilder().setTbname(table).setOpValue(3)
                        .addAfter(Value.newBuilder().setColumnName("TEST_DDL").setValueString("42")).build()).iterator();
        List<TapEvent> events = read(table, new TapField("id", "INT"), input);
        assertEquals(4, events.size());
        TapNewFieldEvent event = (TapNewFieldEvent) events.get(0);
        assertEquals(add, event.getOriginDDL());
        assertEquals("TEST_DDL", event.getNewFields().iterator().next().getName());
        assertEquals("7", ((TapAlterFieldAttributesEvent) events.get(1)).getDefaultChange().getAfter());
        assertNull(((TapAlterFieldAttributesEvent) events.get(2)).getDefaultChange().getAfter());
        assertEquals("42", String.valueOf(((TapInsertRecordEvent) events.get(3)).getAfter().get("TEST_DDL")));
    }

    @Test
    void decimalDefaultsPreservePrecisionOriginAndSourceTime() throws Throwable {
        String table = "oms_express_detail";
        String alter = "ALTER TABLE db_test.oms_express_detail ALTER COLUMN TEST_DECIMAL ";
        String set = "-- client\r\n# metadata\n" + alter + "SET DEFAULT 1.00;";
        String drop = alter + "DROP DEFAULT;";
        Iterator<ReadLogPayload> input = List.of(ddl(set), ddl(drop),
                ReadLogPayload.newBuilder().setTbname(table).setOpValue(3)
                        .addAfter(Value.newBuilder().setColumnName("TEST_DECIMAL").setValueString("42.25")).build()).iterator();
        List<TapEvent> events = read(table, new TapField("TEST_DECIMAL", "DECIMAL(10,2)"), input);
        assertEquals(3, events.size());
        for (int i = 0; i < 2; i++) {
            TapAlterFieldAttributesEvent change = (TapAlterFieldAttributesEvent) events.get(i);
            assertEquals(i == 0 ? set : drop, change.getOriginDDL());
            assertEquals(1798624822000L, change.getReferenceTime().longValue());
            assertEquals("DECIMAL(10,2)", change.getDataTypeChange().getAfter());
            assertEquals(i == 0 ? "1.00" : null, change.getDefaultChange().getAfter());
        }
        assertEquals(new java.math.BigDecimal("42.25"), ((TapInsertRecordEvent) events.get(2)).getAfter().get("TEST_DECIMAL"));
    }

    private List<TapEvent> read(String table, TapField field, Iterator<ReadLogPayload> input) throws Throwable {
        KVReadOnlyMap<TapTable> tables = mock(KVReadOnlyMap.class);
        when(tables.get(table)).thenReturn(new TapTable(table).add(field));
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "test") {
            @Override protected void initSource() { }
        };
        List<TapEvent> events = new CopyOnWriteArrayList<>();
        CountDownLatch inserted = new CountDownLatch(1);
        reader.init(List.of(table), tables, 0L, 1, StreamReadConsumer.create((batch, offset) -> {
            events.addAll(batch);
            if (batch.stream().anyMatch(TapInsertRecordEvent.class::isInstance)) inserted.countDown();
        }));
        // Keep the source open until the asynchronous consumer has delivered the last row.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        reader.run(new Iterator<ReadLogPayload>() {
            public boolean hasNext() {
                if (input.hasNext()) return true;
                try {
                    inserted.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return false;
            }
            public ReadLogPayload next() { return input.next(); }
        }, () -> inserted.getCount() > 0 && System.nanoTime() < deadline);
        return events;
    }
}
