package io.tapdata.it.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.kafka.AbsSchemaMode;
import io.tapdata.kafka.KafkaEnhancedConnector;
import io.tapdata.kafka.constants.KafkaSchemaMode;
import io.tapdata.kafka.schema_mode.CustomSchemaMode;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Schema-mode coverage for kafka_enhanced.
 *
 * <p>STANDARD and ORIGINAL are bidirectional; CANAL / DEBEZIUM / FLINK_CDC are target(JSON) formats and
 * are asserted on the wire because their {@code toTapEvent} is intentionally not implemented by the
 * connector (Kafka is also a general-purpose JSON producer for those ecosystems).</p>
 */
@DisplayName("Kafka Enhanced schema mode IT")
class KafkaEnhancedSchemaModeIT {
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

    private static TapTable originalTable(String topic) {
        return new TapTable(topic)
                .add(new TapField("partition", "INTEGER").primaryKeyPos(1))
                .add(new TapField("offset", "LONG").primaryKeyPos(2))
                .add(new TapField("timestamp", "TIMESTAMP(3)"))
                .add(new TapField("timestampType", "STRING(64)"))
                .add(new TapField("headers", "ARRAY"))
                .add(new TapField("key", "STRING"))
                .add(new TapField("value", "STRING"));
    }

    private static Map<String, Object> row(long id, String name, Object amount) {
        return KafkaEnhancedITSupport.row("id", id, "name", name, "amount", amount);
    }

    private static KafkaEnhancedITSupport startCustom(TapTable table) throws Throwable {
        String script;
        try (InputStream spec = KafkaEnhancedSchemaModeIT.class.getResourceAsStream("/spec_kafka_enhanced.json")) {
            assertNotNull(spec);
            script = JSON.parseObject(new String(spec.readAllBytes(), StandardCharsets.UTF_8))
                    .getJSONObject("configOptions").getJSONObject("node").getJSONObject("properties")
                    .getJSONObject("processScript").getString("default");
        }
        KafkaEnhancedConnector connector = new KafkaEnhancedConnector() {
            @Override
            protected Map<KafkaSchemaMode, AbsSchemaMode.Factory> schemaModeOverrides() {
                return Map.of(KafkaSchemaMode.CUSTOM, service -> new CustomSchemaMode(service) {
                    @Override
                    protected String initBuildInMethod() {
                        // The template uses no iengine-common helpers in the standalone connector IT.
                        return "";
                    }
                });
            }
        };
        return KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("CUSTOM").nodeConfig("processScript", script), connector);
    }

    @Test
    @DisplayName("CUSTOM default script writes keyed DML images and operation headers")
    void should_write_custom_default_dml() throws Throwable {
        try (KafkaEnhancedITSupport it = startCustom(table(KafkaEnhancedITSupport.newTopicName()))) {
            Map<String, Object> before = row(1L, "before", 1);
            Map<String, Object> after = row(1L, "after", 2);
            assertNoError(it.write(List.of(it.insert(before),
                    TapUpdateRecordEvent.create().table(it.topic()).before(before).after(after),
                    TapDeleteRecordEvent.create().table(it.topic()).before(after))));
            List<ConsumerRecord<byte[], byte[]>> records = it.readRaw(3);
            assertEquals(3, records.size());
            for (ConsumerRecord<byte[], byte[]> record : records) {
                assertEquals(Map.of("id", 1), JSON.parseObject(KafkaEnhancedITSupport.keyText(record)));
            }
            Map<String, JSONObject> byOp = records.stream().collect(Collectors.toMap(
                    record -> KafkaEnhancedITSupport.header(record, "op"),
                    record -> JSON.parseObject(KafkaEnhancedITSupport.text(record))));
            JSONObject first = JSON.parseObject(JSON.toJSONString(before));
            JSONObject second = JSON.parseObject(JSON.toJSONString(after));
            assertEquals(Map.of("after", first), byOp.get("INSERT"));
            assertEquals(Map.of("before", first, "after", second), byOp.get("UPDATE"));
            assertEquals(Map.of("before", second), byOp.get("DELETE"));
        }
    }

    @Test
    @DisplayName("CUSTOM default script leaves the key absent for a table without a primary key")
    void should_write_custom_default_without_key() throws Throwable {
        TapTable table = new TapTable(KafkaEnhancedITSupport.newTopicName())
                .add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));
        try (KafkaEnhancedITSupport it = startCustom(table)) {
            assertNoError(it.write(List.of(it.insert(KafkaEnhancedITSupport.row("name", "unkeyed")))));
            ConsumerRecord<byte[], byte[]> record = it.readRaw(1).get(0);
            assertNull(record.key());
            assertEquals("INSERT", KafkaEnhancedITSupport.header(record, "op"));
            assertEquals(Map.of("after", Map.of("name", "unkeyed")),
                    JSON.parseObject(KafkaEnhancedITSupport.text(record)));
        }
    }

    @Test
    @DisplayName("STANDARD mode round-trips DML envelope, namespaces and event types")
    void should_round_trip_standard_mode_dml() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("STANDARD"))) {
            TapInsertRecordEvent insert = it.insert(row(1L, "inserted", 1D));
            insert.database("db1").schema("schema1");
            TapUpdateRecordEvent update = TapUpdateRecordEvent.create().table(it.topic())
                    .before(row(2L, "before", 2D)).after(row(2L, "after", 3D));
            update.database("db1").schema("schema1");
            TapDeleteRecordEvent delete = TapDeleteRecordEvent.create().table(it.topic())
                    .before(row(3L, "deleted", 4D));
            delete.database("db1").schema("schema1");
            assertNoError(it.write(List.of(insert, update, delete)));

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(3);
            assertEquals(List.of("DML:INSERT", "DML:UPDATE", "DML:DELETE"),
                    raw.stream().map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)).getString("op"))
                            .collect(Collectors.toList()));
            for (ConsumerRecord<byte[], byte[]> record : raw) {
                JSONObject message = JSON.parseObject(KafkaEnhancedITSupport.text(record));
                assertEquals(it.topic(), message.getString("table"));
                assertEquals(List.of("db1", "schema1"),
                        message.getJSONArray("namespaces").toJavaList(String.class),
                        "STANDARD envelope must carry database/schema namespaces");
                assertNotNull(message.getLong("ts"));
                assertNotNull(message.getLong("opTs"));
            }

            List<TapEvent> readBack = it.readAll(3);
            assertEquals(3, readBack.size());
            TapInsertRecordEvent readInsert = (TapInsertRecordEvent) readBack.get(0);
            assertEquals(List.of("db1", "schema1"), readInsert.getNamespaces());
            TapUpdateRecordEvent readUpdate = (TapUpdateRecordEvent) readBack.get(1);
            assertEquals("before", readUpdate.getBefore().get("name"));
            assertEquals("after", readUpdate.getAfter().get("name"));
            assertTrue(readBack.get(2) instanceof TapDeleteRecordEvent);
        }
    }

    @Test
    @DisplayName("CANAL mode writes the Canal JSON shape with type/data/old/pkNames/dbType")
    void should_write_canal_format() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("CANAL"))) {
            assertNoError(it.write(List.of(
                    TapInsertRecordEvent.create().table(it.topic()).after(row(1L, "inserted", 1D)),
                    TapUpdateRecordEvent.create().table(it.topic()).before(row(2L, "before", 2D))
                            .after(row(2L, "after", 3D)),
                    TapDeleteRecordEvent.create().table(it.topic()).before(row(3L, "deleted", 4D)))));

            List<JSONObject> messages = it.readRaw(3).stream()
                    .map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)))
                    .collect(Collectors.toList());
            assertEquals(List.of("INSERT", "UPDATE", "DELETE"),
                    messages.stream().map(message -> message.getString("type")).collect(Collectors.toList()));
            for (JSONObject message : messages) {
                assertEquals(it.topic(), message.getString("table"));
                assertFalse(message.getBooleanValue("isDdl"));
                assertEquals(0, message.getIntValue("id"));
                assertNotNull(message.getLong("es"));
                assertNotNull(message.getLong("ts"));
                JSONArray pkNames = message.getJSONArray("pkNames");
                assertEquals(List.of("id"), pkNames.toJavaList(String.class));
                assertEquals("LONG", message.getJSONObject("dbType").getString("id"),
                        "dbType must carry TAP field types");
            }
            assertEquals("inserted", messages.get(0).getJSONObject("data").getString("name"));
            assertEquals("after", messages.get(1).getJSONObject("data").getString("name"));
            assertEquals("before", messages.get(1).getJSONObject("old").getString("name"));
            assertEquals("deleted", messages.get(2).getJSONObject("data").getString("name"));
            assertNull(messages.get(2).get("old"));
        }
    }

    @Test
    @DisplayName("DEBEZIUM mode writes the Debezium JSON shape with op/source/before/after")
    void should_write_debezium_format() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("DEBEZIUM"))) {
            TapInsertRecordEvent insert = TapInsertRecordEvent.create().table(it.topic())
                    .after(row(1L, "inserted", 1D));
            insert.database("db1").schema("schema1");
            assertNoError(it.write(List.of(
                    insert,
                    TapUpdateRecordEvent.create().table(it.topic()).before(row(2L, "before", 2D))
                            .after(row(2L, "after", 3D)),
                    TapDeleteRecordEvent.create().table(it.topic()).before(row(3L, "deleted", 4D)))));

            List<JSONObject> messages = it.readRaw(3).stream()
                    .map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)))
                    .collect(Collectors.toList());
            assertEquals(List.of("c", "u", "d"),
                    messages.stream().map(message -> message.getString("op")).collect(Collectors.toList()));
            for (JSONObject message : messages) {
                assertEquals(it.topic(), message.getJSONObject("source").getString("table"));
                assertEquals("false", message.getJSONObject("source").getString("snapshot"));
                assertNotNull(message.getLong("ts_ms"));
            }
            assertEquals("db1", messages.get(0).getJSONObject("source").getString("db"));
            assertEquals("schema1", messages.get(0).getJSONObject("source").getString("schema"));
            assertEquals("inserted", messages.get(0).getJSONObject("after").getString("name"));
            assertEquals("before", messages.get(1).getJSONObject("before").getString("name"));
            assertEquals("after", messages.get(1).getJSONObject("after").getString("name"));
            assertEquals("deleted", messages.get(2).getJSONObject("before").getString("name"));
            assertNull(messages.get(2).get("after"));
        }
    }

    @Test
    @DisplayName("FLINK_CDC mode writes +I/-U/+U/-D records")
    void should_write_flink_cdc_format() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("FLINK_CDC"))) {
            assertNoError(it.write(List.of(
                    TapInsertRecordEvent.create().table(it.topic()).after(row(1L, "inserted", 1D)),
                    TapUpdateRecordEvent.create().table(it.topic()).before(row(2L, "before", 2D))
                            .after(row(2L, "after", 3D)),
                    TapDeleteRecordEvent.create().table(it.topic()).before(row(3L, "deleted", 4D)))));

            List<JSONObject> messages = it.readRaw(4).stream()
                    .map(record -> JSON.parseObject(KafkaEnhancedITSupport.text(record)))
                    .collect(Collectors.toList());
            assertEquals(4, messages.size(), "an update becomes -U + +U");
            assertEquals(List.of("+I", "-U", "+U", "-D"),
                    messages.stream().map(message -> message.getString("op")).collect(Collectors.toList()));
            assertEquals(1, messages.get(0).getJSONObject("data").getIntValue("id"));
            assertEquals("before", messages.get(1).getJSONObject("data").getString("name"));
            assertEquals("after", messages.get(2).getJSONObject("data").getString("name"));
            assertEquals("deleted", messages.get(3).getJSONObject("data").getString("name"));
        }
    }

    @Test
    @DisplayName("ORIGINAL mode round-trips key/value/metadata through writeRecord and batchRead")
    void should_round_trip_original_mode_events() throws Throwable {
        TapTable table = originalTable(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("ORIGINAL").keySerialization("String").valueSerialization("String"))) {
            TapInsertRecordEvent insert = TapInsertRecordEvent.create().table(it.topic())
                    .after(KafkaEnhancedITSupport.row("key", "wk", "value", "wv"));
            assertNoError(it.write(List.of(insert)));

            ConsumerRecord<byte[], byte[]> raw = it.readRaw(1).get(0);
            assertEquals("wk", KafkaEnhancedITSupport.keyText(raw));
            assertEquals("wv", KafkaEnhancedITSupport.text(raw));

            List<TapEvent> readBack = it.readAll(1);
            TapInsertRecordEvent readInsert = (TapInsertRecordEvent) readBack.get(0);
            Map<String, Object> after = readInsert.getAfter();
            assertEquals("wk", after.get("key"));
            assertEquals("wv", after.get("value"));
            assertEquals(0, ((Number) after.get("partition")).intValue());

            KafkaEnhancedITSupport.FilterQueryResult query = it.query(TapAdvanceFilter.create().limit(1));
            assertNull(query.error);
            assertEquals(1, query.results.resultSize());
            assertEquals("wk", query.results.getResults().get(0).get("key"));
        }
    }

    private static void assertNoError(io.tapdata.pdk.apis.entity.WriteListResult<TapRecordEvent> result) {
        Map<TapRecordEvent, Throwable> errors = result.getErrorMap();
        assertTrue(null == errors || errors.isEmpty(), "write should not produce errors: " + errors);
    }
}
