package io.tapdata.it.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.numberrule.KafkaItSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Target DDL + source DDL round-trip coverage for kafka_enhanced.
 *
 * <p>Field DDL is written through the connector's target DDL functions and read back through
 * streamRead, so the test covers both halves of the DDL capability (processDDL and toTapEvent).</p>
 *
 * <p>Scope note: without Schema Registry the DDL path is only usable with schemaMode=STANDARD. With
 * STANDARD_JSON the connector currently ships a byte[] DDL payload to the String producer serializer,
 * so this suite deliberately uses STANDARD and records the STANDARD_JSON limitation in src/it/README.md.
 * The registry-based DDL suite remains {@code io.tapdata.it.ddl.KafkaEnhancedDdlIT}.</p>
 */
@DisplayName("Kafka Enhanced field DDL IT")
class KafkaEnhancedTopicDdlIT {
    @AfterAll
    static void releaseKafkaLease() {
        KafkaItSupport.releaseLease();
    }

    private static TapTable table(String topic) {
        return new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"))
                .add(new TapField("amount", "NUMBER(19,4)").pureDataType("decimal").precision(19).scale(4));
    }

    @Test
    @DisplayName("all four field DDL events are written to Kafka and read back through streamRead")
    void should_stream_all_field_ddl_events() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("STANDARD"))) {
            KafkaEnhancedITSupport.StreamCapture capture = it.startStream(it.endOffset());
            capture.awaitHeartbeat(1, Duration.ofSeconds(10));

            it.newField(it.topic(), new TapField("added_col", "STRING"));
            it.alterFieldAttributes(it.topic(), "name", false);
            it.alterFieldName(it.topic(), "name", "renamed");
            it.dropField(it.topic(), "amount");
            capture.awaitDdlAtLeast(4, Duration.ofSeconds(30));

            assertNull(capture.error(), () -> "stream failed: " + capture.error());
            List<TapDDLEvent> ddls = KafkaEnhancedITSupport.eventsOfType(capture.nonHeartbeatEvents(), TapDDLEvent.class);
            assertEquals(4, ddls.size(), "every field DDL call must be readable as a TapDDLEvent: " + ddls);
            assertTrue(ddls.stream().allMatch(event -> it.topic().equals(event.getTableId())),
                    "every DDL event must carry the table id");

            TapNewFieldEvent newField = (TapNewFieldEvent) ddls.get(0);
            assertEquals(1, newField.getNewFields().size());
            assertEquals("added_col", newField.getNewFields().get(0).getName());
            assertEquals("STRING", newField.getNewFields().get(0).getDataType());

            TapAlterFieldAttributesEvent alterAttributes = (TapAlterFieldAttributesEvent) ddls.get(1);
            assertEquals("name", alterAttributes.getFieldName());
            assertEquals(Boolean.FALSE, alterAttributes.getNullableChange().getAfter());

            TapAlterFieldNameEvent alterName = (TapAlterFieldNameEvent) ddls.get(2);
            assertEquals("name", alterName.getNameChange().getBefore());
            assertEquals("renamed", alterName.getNameChange().getAfter());

            TapDropFieldEvent dropField = (TapDropFieldEvent) ddls.get(3);
            assertEquals("amount", dropField.getFieldName());

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(4);
            assertEquals(List.of("DDL:NEW_FIELD", "DDL:ALTER_FIELD_ATTRIBUTES",
                            "DDL:ALTER_FIELD_NAME", "DDL:DROP_FIELD"),
                    raw.stream().map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)).getString("op"))
                            .collect(Collectors.toList()));
            for (ConsumerRecord<byte[], byte[]> record : raw) {
                JSONObject message = JSON.parseObject(KafkaEnhancedITSupport.text(record));
                assertEquals(it.topic(), message.getString("table"));
                assertFalse(message.getJSONObject("data").isEmpty(), "DDL payload must not be empty");
            }
            capture.stop();
        }
    }

    @Test
    @DisplayName("DDL and DML interleave in write order and DML continues after the DDL")
    void should_stream_ddl_and_dml_in_order() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("STANDARD"))) {
            KafkaEnhancedITSupport.StreamCapture capture = it.startStream(it.endOffset());
            capture.awaitHeartbeat(1, Duration.ofSeconds(10));

            it.write(List.of(it.insert(KafkaEnhancedITSupport.row("id", 1L, "name", "before-ddl", "amount", 1D))));
            it.newField(it.topic(), new TapField("added_col", "STRING"));
            it.write(List.of(it.insert(KafkaEnhancedITSupport.row("id", 2L, "name", "after-ddl", "amount", 2D))));
            capture.awaitAtLeast(3, Duration.ofSeconds(30));

            List<TapEvent> events = capture.nonHeartbeatEvents();
            assertEquals(3, events.size(), "one DML + one DDL + one DML expected: " + events);
            assertTrue(events.get(0) instanceof TapInsertRecordEvent);
            assertTrue(events.get(1) instanceof TapNewFieldEvent,
                    "DDL must arrive between the two DML records: " + events);
            assertTrue(events.get(2) instanceof TapInsertRecordEvent);

            assertEquals(1L, ((Number) ((TapInsertRecordEvent) events.get(0)).getAfter().get("id")).longValue());
            assertEquals(2L, ((Number) ((TapInsertRecordEvent) events.get(2)).getAfter().get("id")).longValue());
            assertEquals("after-ddl", ((TapInsertRecordEvent) events.get(2)).getAfter().get("name"));
            capture.stop();
        }
    }
}
