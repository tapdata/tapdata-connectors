package io.tapdata.it.kafka;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Connection / topic lifecycle / schema discovery coverage for kafka_enhanced.
 *
 * <p>Covers these registered functions: connectionTest, tableCount, getTableNames, discoverSchema,
 * createTableV2, dropTable, alterTableTTL.</p>
 */
@DisplayName("Kafka Enhanced connection and schema IT")
class KafkaEnhancedConnectionIT {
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
    @DisplayName("connectionTest reports broker and Kafka service success plus DDL capabilities")
    void should_pass_connection_test_and_report_ddl_capabilities() throws Throwable {
        KafkaEnhancedITSupport.ConnectionTestResult result = KafkaEnhancedITSupport.testConnection(Map.of(
                "clusterURI", KafkaItSupport.brokers(),
                "schemaMode", "STANDARD_JSON"));

        assertFalse(result.items.isEmpty(), "connectionTest must return at least one TestItem");
        assertTrue(result.items.stream().allMatch(TestItem::isSuccess),
                "all connection test items should succeed: " + result.items);
        assertEquals(KafkaItSupport.brokers(), result.options.getConnectionString(),
                "connection string should be reported back to the engine");
        assertEquals(Set.of("new_field_event", "alter_field_name_event", "alter_field_attributes_event",
                        "drop_field_event"), result.ddlCapabilities(),
                "Kafka Enhanced claims the four field DDL capabilities");
    }

    @Test
    @DisplayName("errorHandle requests a retry and provides a re-initialization hook")
    void should_request_retry_on_error() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            RetryOptions retry = it.functions().getErrorHandleFunction()
                    .needRetry(it.context(), PDKMethod.SOURCE_STREAM_READ, new RuntimeException("simulated failure"));
            assertTrue(retry.isNeedRetry(), "Kafka Enhanced must ask the engine to retry a failed operation");
            assertNotNull(retry.getBeforeRetryMethod(), "retry must stop and restart the connector before running again");
        }
    }

    @Test
    @DisplayName("connectionTest fails an unreachable broker without throwing")
    void should_fail_connection_test_for_unreachable_broker() throws Throwable {
        KafkaEnhancedITSupport.ConnectionTestResult result = KafkaEnhancedITSupport.testConnection(Map.of(
                "clusterURI", "127.0.0.1:1",
                "schemaMode", "STANDARD_JSON"));

        assertFalse(result.allPassed(), "unreachable broker must not be reported as success: " + result.items);
        assertTrue(result.items.stream().anyMatch(item -> item.getResult() == TestItem.RESULT_FAILED),
                "at least one item must be marked failed");
        assertTrue(result.items.stream().anyMatch(item -> item.getItem().contains("name server")),
                "host/port check should run before cluster connection: " + result.items);
    }

    @Test
    @DisplayName("getTableNames lists user topics in batches and excludes internal topics")
    void should_list_topics_in_batches_and_skip_internal_topics() throws Throwable {
        String first = KafkaEnhancedITSupport.newTopicName();
        String prefixedTopic = "__" + KafkaEnhancedITSupport.newTopicName();
        TapTable table = table(first);
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).extraTopics(List.of(prefixedTopic)))) {
            Set<String> internalTopics = it.internalTopicNames();
            List<List<String>> batches = new ArrayList<>();
            it.functions().getGetTableNamesFunction().tableNames(it.context(), 1, batches::add);

            List<String> names = batches.stream().flatMap(List::stream).collect(Collectors.toList());
            assertTrue(names.contains(first), "own topic must be listed: " + names);
            assertTrue(names.contains(prefixedTopic), "user topic with a __ prefix must be listed: " + names);
            assertFalse(names.stream().anyMatch(internalTopics::contains),
                    () -> "broker-marked internal topics " + internalTopics + " must be filtered out of " + names);
            assertEquals(names.size(), names.stream().distinct().count(),
                    "no topic may be reported twice: " + names);
            assertTrue(batches.stream().noneMatch(List::isEmpty), "tableNames must not emit empty batches");
            assertEquals(names.size(), it.tableCount(), "tableCount should use the same topic list");
        }
    }

    @Test
    @DisplayName("createTableV2 creates a topic, reports tableExists, and increases existing partitions")
    void should_create_topic_with_configured_partitions_and_reuse_it() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).createTopic(false).partitions(3))) {
            assertFalse(it.topicExists(it.topic()), "harness must start without the topic");

            CreateTableOptions created = it.createTable(table);
            assertEquals(Boolean.FALSE, created.getTableExists(), "first create must report tableExists=false");
            assertEquals(3, it.partitionCount(it.topic()), "partitionSize must be honored");
            assertEquals(1, it.replicaCount(it.topic()), "replicasSize must be honored");

            CreateTableOptions reused = it.createTable(table);
            assertEquals(Boolean.TRUE, reused.getTableExists(), "second create must report tableExists=true");
            assertEquals(3, it.partitionCount(it.topic()), "same partition count must not change the topic");

            it.context().getNodeConfig().put("partitionSize", 5);
            it.createTable(table);
            assertEquals(5, it.partitionCount(it.topic()), "larger partitionSize must increase partitions");
        }
    }

    @Test
    @DisplayName("dropTable removes the topic and is idempotent for a missing topic")
    void should_drop_topic_and_ignore_unknown_topic() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).createTopic(false))) {
            it.createTable(table);
            assertTrue(it.topicExists(it.topic()));

            it.dropTable(it.topic());
            assertFalse(it.topicExists(it.topic()), "topic must be gone after dropTable");

            it.dropTable(it.topic());
            assertFalse(it.topicExists(it.topic()), "dropping a missing topic must not recreate it");
        }
    }

    @Test
    @DisplayName("alterTableTTL maps duration to retention.ms and null to infinite retention")
    void should_alter_topic_retention_and_reset_to_infinite() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table))) {
            it.alterTableTtl(it.topic(), Duration.ofHours(2));
            assertEquals(String.valueOf(Duration.ofHours(2).toMillis()),
                    it.topicConfig(it.topic(), "retention.ms"), "duration must be written as retention.ms");

            it.alterTableTtl(it.topic(), null);
            assertEquals("-1", it.topicConfig(it.topic(), "retention.ms"),
                    "null duration must mean infinite retention");
        }
    }

    @Test
    @DisplayName("discoverSchema derives envelope and after.* fields from STANDARD_JSON messages")
    void should_discover_schema_from_standard_json_messages() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            it.write(List.of(it.insert(KafkaEnhancedITSupport.row(
                    "id", 1L, "name", "row-1", "amount", 12.34D))));

            List<TapTable> discovered = it.discoverSchema();
            assertEquals(1, discovered.size());
            TapTable schema = discovered.get(0);
            assertEquals(it.topic(), schema.getId());
            Set<String> fields = schema.getNameFieldMap().keySet();
            assertTrue(fields.contains("op"), "STANDARD_JSON discovery must expose op: " + fields);
            assertTrue(fields.contains("table"), "STANDARD_JSON discovery must expose table: " + fields);
            assertTrue(fields.contains("ts"), "STANDARD_JSON discovery must expose ts: " + fields);
            assertTrue(fields.contains("after.id"), "business fields are discovered under after.*: " + fields);
            assertTrue(fields.contains("after.name"), "business fields are discovered under after.*: " + fields);
            assertTrue(fields.contains("after.amount"), "business fields are discovered under after.*: " + fields);
        }
    }

    @Test
    @DisplayName("discoverSchema returns business fields directly for STANDARD mode")
    void should_discover_schema_from_standard_messages() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("STANDARD"))) {
            it.write(List.of(it.insert(KafkaEnhancedITSupport.row(
                    "id", 1L, "name", "row-1", "amount", 12.34D))));

            TapTable schema = it.discoverSchema().get(0);
            Set<String> fields = schema.getNameFieldMap().keySet();
            assertEquals(Set.of("id", "name", "amount"), fields,
                    "STANDARD mode must discover business fields without the envelope: " + fields);
        }
    }

    @Test
    @DisplayName("discoverSchema returns the fixed Kafka metadata model for ORIGINAL mode")
    void should_discover_original_topic_metadata_schema() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("ORIGINAL").keySerialization("String").valueSerialization("String"))) {
            TapTable schema = it.discoverSchema().get(0);
            assertEquals(Set.of("partition", "offset", "timestamp", "timestampType", "headers",
                            "headers.key", "headers.value", "key", "value"),
                    schema.getNameFieldMap().keySet(), "ORIGINAL mode must expose the Kafka metadata columns");
            assertEquals(2, schema.primaryKeys().size(), "partition + offset identify a Kafka record");
        }
    }

    @Test
    @DisplayName("discoverSchema handles an empty topic without failing")
    void should_discover_schema_of_empty_topic_without_error() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).batchMaxDelay(200))) {
            List<TapTable> discovered = it.discoverSchema();
            assertEquals(1, discovered.size());
            assertEquals(it.topic(), discovered.get(0).getId());
            assertTrue(null == discovered.get(0).getNameFieldMap()
                            || discovered.get(0).getNameFieldMap().isEmpty(),
                    "empty topic should yield an empty schema instead of an exception");
        }
    }

    @Test
    @DisplayName("discoverSchema resolves multiple topics in one call")
    void should_discover_multiple_topics_in_one_call() throws Throwable {
        String topicA = KafkaEnhancedITSupport.newTopicName();
        String topicB = KafkaEnhancedITSupport.newTopicName();
        TapTable tableA = table(topicA);
        TapTable tableB = table(topicB);
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .topic(topicA).table(tableA).tables(List.of(tableA, tableB)).schemaMode("STANDARD"))) {
            it.write(tableA, List.of(it.insert(KafkaEnhancedITSupport.row(
                    "id", 1L, "name", "a", "amount", 1D))));
            it.write(tableB, List.of(insertFor(topicB, KafkaEnhancedITSupport.row(
                    "id", 2L, "name", "b", "amount", 2D))));

            List<TapTable> discovered = it.discoverSchema(List.of(topicA, topicB));
            assertEquals(Set.of(topicA, topicB),
                    discovered.stream().map(TapTable::getId).collect(Collectors.toSet()),
                    "both requested topics must be discovered");
            assertTrue(discovered.stream().allMatch(schema -> schema.getNameFieldMap().containsKey("id")),
                    "every discovered table must contain the id field");
        }
    }

    private static io.tapdata.entity.event.dml.TapInsertRecordEvent insertFor(String topic, Map<String, Object> row) {
        return io.tapdata.entity.event.dml.TapInsertRecordEvent.create().table(topic).after(row);
    }
}
