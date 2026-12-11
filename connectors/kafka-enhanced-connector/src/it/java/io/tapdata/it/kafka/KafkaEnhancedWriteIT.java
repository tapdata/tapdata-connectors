package io.tapdata.it.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUnknownRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.kafka.KafkaConfig;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.exception.NotSupportedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Target-side coverage for kafka_enhanced: writeRecord DML/keys/partitioning/null/TapValue mapping,
 * splitUpdatePk, combinePushTopic, producer configuration and error propagation.
 */
@DisplayName("Kafka Enhanced write IT")
class KafkaEnhancedWriteIT {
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

    private static TapInsertRecordEvent insertFor(String topic, Map<String, Object> row) {
        return TapInsertRecordEvent.create().table(topic).after(row);
    }

    private static Map<String, Object> row(long id, String name, Object amount) {
        return KafkaEnhancedITSupport.row("id", id, "name", name, "amount", amount);
    }

    @Test
    @DisplayName("writeRecord accepts INSERT/UPDATE/DELETE and reports counts plus envelope operations")
    void should_write_insert_update_delete_and_report_counts() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            TapInsertRecordEvent insert = it.insert(row(1L, "inserted", 1D));
            TapUpdateRecordEvent update = TapUpdateRecordEvent.create().table(it.topic())
                    .before(row(2L, "before", 2D))
                    .after(row(2L, "after", 3D));
            TapDeleteRecordEvent delete = TapDeleteRecordEvent.create().table(it.topic())
                    .before(row(3L, "deleted", 4D));

            WriteListResult<TapRecordEvent> result = it.write(List.of(insert, update, delete));
            assertNoError(result);
            assertEquals(1, result.getInsertedCount());
            assertEquals(1, result.getModifiedCount());
            assertEquals(1, result.getRemovedCount());

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(3);
            assertEquals(3, raw.size());
            assertEquals(List.of("DML:INSERT", "DML:UPDATE", "DML:DELETE"),
                    raw.stream().map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)).getString("op"))
                            .collect(Collectors.toList()),
                    "wire format must preserve the operation for every DML type");

            List<TapEvent> readBack = it.readAll(3);
            assertEquals(3, readBack.size());
            assertEquals("inserted", ((TapInsertRecordEvent) readBack.get(0)).getAfter().get("name"));
            TapUpdateRecordEvent readUpdate = (TapUpdateRecordEvent) readBack.get(1);
            assertEquals("before", readUpdate.getBefore().get("name"));
            assertEquals("after", readUpdate.getAfter().get("name"));
            assertEquals("deleted", ((TapDeleteRecordEvent) readBack.get(2)).getBefore().get("name"));
        }
    }

    @Test
    @DisplayName("primary key is written as a JSON key and used for deterministic partition routing")
    void should_write_key_and_partition_from_primary_key() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).partitions(3))) {
            assertNoError(it.write(List.of(it.insert(row(42L, "answer", 42D)))));
            assertNoError(it.write(List.of(it.insert(row(42L, "answer-again", 43D)))));
            assertNoError(it.write(List.of(it.insert(row(7L, "seven", 7D)))));

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(3);
            assertEquals(3, raw.size());
            Map<Integer, Integer> partitionByKey = new java.util.HashMap<>();
            for (ConsumerRecord<byte[], byte[]> record : raw) {
                String key = KafkaEnhancedITSupport.keyText(record);
                assertTrue(key != null && key.startsWith("{"), "primary key must be a JSON key: " + key);
                JSONObject keyJson = JSON.parseObject(key);
                int partition = record.partition();
                assertTrue(partition >= 0 && partition < 3, "partition must follow topic partition count");
                Integer previous = partitionByKey.put(keyJson.getIntValue("id"), partition);
                if (null != previous) {
                    assertEquals(previous, partition, "same key must always route to the same partition");
                }
            }
            assertEquals(Set.of(7, 42), partitionByKey.keySet());
        }
    }

    @Test
    @DisplayName("a table without primary key writes messages without a Kafka key")
    void should_write_without_key_when_table_has_no_primary_key() throws Throwable {
        TapTable table = new TapTable(KafkaEnhancedITSupport.newTopicName())
                .add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"))
                .add(new TapField("amount", "NUMBER(19,4)").pureDataType("decimal").precision(19).scale(4));
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoError(it.write(List.of(it.insert(KafkaEnhancedITSupport.row("name", "no-pk", "amount", 1D)))));
            ConsumerRecord<byte[], byte[]> raw = it.readRaw(1).get(0);
            assertNull(raw.key(), "no primary key means no Kafka key");
            assertTrue(KafkaEnhancedITSupport.text(raw).contains("\"name\":\"no-pk\""));
        }
    }

    @Test
    @DisplayName("explicit null is kept and a missing field stays missing")
    void should_preserve_explicit_null_and_omit_missing_fields() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoError(it.write(List.of(it.insert(KafkaEnhancedITSupport.row("id", 1L, "name", null)))));

            String raw = KafkaEnhancedITSupport.text(it.readRaw(1).get(0));
            assertTrue(raw.contains("\"name\":null"), "explicit null must stay null: " + raw);
            assertFalse(raw.contains("\"amount\""), "missing field must not be added as null: " + raw);

            Map<String, Object> after = ((TapInsertRecordEvent) it.readAll(1).get(0)).getAfter();
            assertTrue(after.containsKey("name"), "explicit null must be present");
            assertNull(after.get("name"));
            assertFalse(after.containsKey("amount"), "missing field must stay absent");
        }
    }

    @Test
    @DisplayName("TapDate/TapTime/TapDateTime values use the connector's text contract")
    void should_write_tap_date_time_values() throws Throwable {
        TapTable table = new TapTable(KafkaEnhancedITSupport.newTopicName())
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("c_date", "DATE"))
                .add(new TapField("c_time", "TIME"))
                .add(new TapField("c_datetime", "DATETIME"));
        ZoneId zone = ZoneId.of("Asia/Shanghai");
        DateTime date = new DateTime(ZonedDateTime.of(2026, 12, 11, 0, 0, 0, 0, zone));
        DateTime time = new DateTime(ZonedDateTime.of(2026, 12, 11, 13, 45, 6, 0, zone));
        DateTime dateTime = new DateTime(ZonedDateTime.of(2026, 12, 11, 13, 45, 6, 123456000, zone));

        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoError(it.write(List.of(it.insert(KafkaEnhancedITSupport.row(
                    "id", 1L,
                    "c_date", new TapDateValue(date),
                    "c_time", new TapTimeValue(time),
                    "c_datetime", new TapDateTimeValue(dateTime))))));

            String raw = KafkaEnhancedITSupport.text(it.readRaw(1).get(0));
            assertTrue(raw.contains("\"c_date\":\"2026-12-11\""), raw);
            assertTrue(raw.contains("\"c_time\":\"13:45:06\""), raw);
            assertTrue(raw.contains("\"c_datetime\":\"2026-12-11 13:45:06.123456\""), raw);

            Map<String, Object> after = ((TapInsertRecordEvent) it.readAll(1).get(0)).getAfter();
            assertEquals("2026-12-11", after.get("c_date"));
            assertEquals("13:45:06", after.get("c_time"));
            assertEquals("2026-12-11 13:45:06.123456", after.get("c_datetime"));
        }
    }

    @Test
    @DisplayName("a primary-key update is split into DELETE + INSERT messages")
    void should_split_primary_key_update_into_delete_and_insert() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            TapUpdateRecordEvent update = TapUpdateRecordEvent.create().table(it.topic())
                    .before(row(1L, "before", 1D))
                    .after(row(2L, "after", 2D));

            WriteListResult<TapRecordEvent> result = it.write(List.of(update));
            assertNoError(result);
            assertEquals(1, result.getInsertedCount(), "split update produces one insert");
            assertEquals(1, result.getRemovedCount(), "split update produces one delete");
            assertEquals(0, result.getModifiedCount());

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(2);
            assertEquals(List.of("DML:DELETE", "DML:INSERT"),
                    raw.stream().map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)).getString("op"))
                            .collect(Collectors.toList()));
            JSONObject delete = JSON.parseObject(KafkaEnhancedITSupport.text(raw.get(0)));
            JSONObject insert = JSON.parseObject(KafkaEnhancedITSupport.text(raw.get(1)));
            assertEquals(1, delete.getJSONObject("before").getIntValue("id"));
            assertEquals(2, insert.getJSONObject("after").getIntValue("id"));
            assertFalse(delete.containsKey("after"));
            assertFalse(insert.containsKey("before"));
        }
    }

    @Test
    @DisplayName("splitUpdatePk=false keeps a single UPDATE message")
    void should_keep_update_message_when_split_disabled() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).nodeConfig("splitUpdatePk", false))) {
            TapUpdateRecordEvent update = TapUpdateRecordEvent.create().table(it.topic())
                    .before(row(1L, "before", 1D))
                    .after(row(2L, "after", 2D));

            WriteListResult<TapRecordEvent> result = it.write(List.of(update));
            assertNoError(result);
            assertEquals(1, result.getModifiedCount());
            assertEquals(0, result.getInsertedCount());
            assertEquals(0, result.getRemovedCount());

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(1);
            assertEquals(1, raw.size());
            JSONObject message = JSON.parseObject(KafkaEnhancedITSupport.text(raw.get(0)));
            assertEquals("DML:UPDATE", message.getString("op"));
            assertEquals(1, message.getJSONObject("before").getIntValue("id"));
            assertEquals(2, message.getJSONObject("after").getIntValue("id"));
        }
    }

    @Test
    @DisplayName("combinePushTopic builds the target topic from table/database/schema placeholders")
    void should_write_with_combined_topic_placeholders() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        String prefix = "it_combined_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String target = prefix + "_" + it_db + "_" + it_schema + "_" + table.getId();
        KafkaEnhancedITSupport.Options options = KafkaEnhancedITSupport.newOptions()
                .table(table)
                .extraTopics(List.of(target))
                .nodeConfig("combinePushTopic", prefix + "_{db_name}_{schema_name}_{table_name}");
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(options)) {
            TapInsertRecordEvent insert = it.insert(row(1L, "combined", 1D));
            insert.database(it_db);
            insert.schema(it_schema);
            assertNoError(it.write(List.of(insert)));

            List<ConsumerRecord<byte[], byte[]>> targetRecords = it.readRaw(target, 1, Duration.ofSeconds(15));
            assertEquals(1, targetRecords.size(), "message must be routed to the combined topic");
            assertEquals(0, it.readRaw(1, Duration.ofSeconds(2)).size(),
                    "source table topic must stay empty when combinePushTopic is set");
            JSONObject message = JSON.parseObject(KafkaEnhancedITSupport.text(targetRecords.get(0)));
            assertEquals(table.getId(), message.getString("table"),
                    "the event table id must remain the source table id");
        }
    }

    @Test
    @DisplayName("producer configuration maps acks, idempotence and compression")
    void should_apply_acks_and_compression_configuration() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).acksType("all").compressionType("gzip"))) {
            KafkaConfig kafkaConfig = new KafkaConfig(it.context(), "it-task");
            Properties producer = kafkaConfig.buildProducerConfig();
            assertEquals("all", producer.get("acks"));
            assertEquals("true", String.valueOf(producer.get("enable.idempotence")));
            assertEquals("gzip", producer.get("compression.type"));

            assertNoError(it.write(List.of(it.insert(row(1L, "compressed", 1D)))));
            assertEquals("compressed",
                    ((TapInsertRecordEvent) it.readAll(1).get(0)).getAfter().get("name"));
        }
    }

    @Test
    @DisplayName("event time becomes the Kafka record timestamp")
    void should_preserve_event_time_as_record_timestamp() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        long eventTime = System.currentTimeMillis() - 10_000L;
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            TapInsertRecordEvent insert = it.insert(row(1L, "timed", 1D));
            insert.setTime(eventTime);
            assertNoError(it.write(List.of(insert)));

            ConsumerRecord<byte[], byte[]> raw = it.readRaw(1).get(0);
            assertEquals(eventTime, raw.timestamp(), "event time must be used as record timestamp");
        }
    }

    @Test
    @DisplayName("writeRecord rejects an unsupported event type instead of silently dropping it")
    void should_reject_unsupported_event_type() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            TapUnknownRecordEvent unknown = TapUnknownRecordEvent.create().value("not-a-dml-event");
            NotSupportedException error = assertThrows(NotSupportedException.class,
                    () -> it.write(List.of(unknown)));
            assertTrue(error.getMessage().contains("TapEvent type"), error.getMessage());
            assertEquals(0, it.readRaw(1, Duration.ofSeconds(2)).size(),
                    "unsupported event must not be written");
        }
    }

    @Test
    @DisplayName("an invalid topic name is surfaced to the caller")
    void should_reject_invalid_topic_name() throws Throwable {
        TapTable table = new TapTable("invalid topic name")
                .add(new TapField("id", "LONG").primaryKeyPos(1));
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).createTopic(false))) {
            Throwable error = assertThrows(Throwable.class,
                    () -> it.write(List.of(insertFor(table.getId(), row(1L, "bad", 1D)))));
            assertTrue(error.getMessage().contains("Invalid topics") || error.getMessage().contains("invalid"),
                    "invalid topic must be reported: " + error.getMessage());
        }
    }

    private static final String it_db = "itdb";
    private static final String it_schema = "itsch";

    private static void assertNoError(WriteListResult<?> result) {
        Map<?, ?> errors = result.getErrorMap();
        assertTrue(null == errors || errors.isEmpty(), "write should not produce errors: " + errors);
    }

    private static Set<Long> ids(List<TapEvent> events) {
        return events.stream()
                .filter(TapInsertRecordEvent.class::isInstance)
                .map(TapInsertRecordEvent.class::cast)
                .map(event -> ((Number) event.getAfter().get("id")).longValue())
                .collect(Collectors.toSet());
    }
}
