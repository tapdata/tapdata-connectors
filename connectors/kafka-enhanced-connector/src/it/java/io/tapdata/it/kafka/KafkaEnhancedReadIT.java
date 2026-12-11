package io.tapdata.it.kafka;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.exception.TapPdkConfigEx;
import io.tapdata.kafka.data.KafkaOffset;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.exception.NotSupportedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Source-side coverage for kafka_enhanced: batchCount, batchRead, streamRead, timestampToStreamOffset,
 * offset persistence and queryByAdvanceFilter.
 */
@DisplayName("Kafka Enhanced read and offset IT")
class KafkaEnhancedReadIT {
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
    @DisplayName("batchCount and batchRead return every message written through writeRecord")
    void should_batch_count_and_read_all_inserted_rows() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            List<io.tapdata.entity.event.dml.TapRecordEvent> events = new ArrayList<>();
            for (long id = 1; id <= 12; id++) {
                events.add(it.insert(row(id, "row-" + id, id * 1.25D)));
            }
            assertNoWriteError(it.write(events));

            assertEquals(12, it.batchCount(), "batchCount must report the exact message count");
            List<TapEvent> readBack = it.readAll(12);
            assertEquals(12, readBack.size());
            Map<Long, Map<String, Object>> rows = rowsById(readBack);
            assertEquals(12, rows.size(), "every id must be read exactly once");
            for (long id = 1; id <= 12; id++) {
                Map<String, Object> row = rows.get(id);
                assertNotNull(row, "missing row " + id);
                assertEquals("row-" + id, row.get("name"));
                assertEquals(id * 1.25D, ((Number) row.get("amount")).doubleValue(), 0.000001D);
            }
        }
    }

    @Test
    @DisplayName("batchRead resumes from a per-partition KafkaTopicOffset")
    void should_batch_read_resume_from_partition_offset() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            for (long id = 1; id <= 5; id++) {
                assertNoWriteError(it.write(List.of(it.insert(row(id, "row-" + id, id)))));
            }

            List<TapEvent> readBack = it.readAll(it.topicOffset(2), 3, Duration.ofSeconds(30));
            assertEquals(3, readBack.size(), "offset 2 on a single partition must return offsets 2,3,4");
            assertEquals(Set.of(3L, 4L, 5L), ids(readBack), "the first two messages must be skipped");
        }
    }

    @Test
    @DisplayName("batchCount and batchRead tolerate an empty topic")
    void should_batch_read_empty_topic() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertEquals(0, it.batchCount());
            assertEquals(0, it.readAll(0, Duration.ofSeconds(2)).size());
        }
    }

    @Test
    @DisplayName("batchRead reads all partitions of a multi-partition topic")
    void should_batch_read_across_multiple_partitions() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).partitions(3))) {
            List<io.tapdata.entity.event.dml.TapRecordEvent> events = new ArrayList<>();
            for (long id = 1; id <= 20; id++) {
                events.add(it.insert(row(id, "row-" + id, id)));
            }
            assertNoWriteError(it.write(events));

            assertEquals(20, it.batchCount());
            List<TapEvent> readBack = it.readAll(20);
            assertEquals(20, readBack.size());
            assertEquals(20, ids(readBack).size(), "all partitions must be drained exactly once");
        }
    }

    @Test
    @DisplayName("streamRead emits a heartbeat first and advances the callback offset")
    void should_stream_read_incremental_with_heartbeat_and_offset() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(it.write(List.of(it.insert(row(1L, "row-1", 1D)))));

            KafkaEnhancedITSupport.StreamCapture capture = it.startStream(it.endOffset());
            capture.awaitHeartbeat(1, Duration.ofSeconds(10));
            assertFalse(capture.heartbeats().isEmpty(), "streamRead must push an initial HeartbeatEvent");

            assertNoWriteError(it.write(List.of(
                    it.insert(row(2L, "row-2", 2D)),
                    it.insert(row(3L, "row-3", 3D)))));
            capture.awaitAtLeast(2, Duration.ofSeconds(30));

            assertNull(capture.error(), () -> "stream failed: " + capture.error());
            assertEquals(Set.of(2L, 3L), ids(capture.nonHeartbeatEvents()),
                    "streaming from the end offset must only deliver new rows");
            KafkaOffset lastOffset = capture.lastOffset();
            assertNotNull(lastOffset, "stream callback must expose a resumable offset");
            assertEquals(it.topic(), lastOffset.keySet().iterator().next());
            assertTrue(lastOffset.get(it.topic()).get(0) >= 3,
                    "offset must advance past every consumed record: " + lastOffset);

            Thread.sleep(500L);
            assertEquals(2, capture.nonHeartbeatEvents().size(), "no duplicate records may be delivered");
            capture.stop();
        }
    }

    @Test
    @DisplayName("streamRead resumes from the saved callback offset without replaying history")
    void should_stream_read_from_saved_offset_without_duplicates() throws Throwable {
        String topic = KafkaEnhancedITSupport.newTopicName();
        TapTable table = table(topic);
        KafkaOffset saved;

        try (KafkaEnhancedITSupport first = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).keepTopicOnClose(true))) {
            assertNoWriteError(first.write(List.of(
                    first.insert(row(1L, "row-1", 1D)),
                    first.insert(row(2L, "row-2", 2D)))));
            KafkaEnhancedITSupport.StreamCapture capture = first.startStream(first.beginningOffset());
            capture.awaitAtLeast(2, Duration.ofSeconds(30));
            assertEquals(Set.of(1L, 2L), ids(capture.nonHeartbeatEvents()));
            saved = capture.lastOffset();
            assertNotNull(saved);
            assertTrue(saved.get(topic).get(0) >= 2, "callback offset must be after the consumed records");
            capture.stop();
        }

        try (KafkaEnhancedITSupport second = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(second.write(List.of(
                    second.insert(row(3L, "row-3", 3D)),
                    second.insert(row(4L, "row-4", 4D)))));
            KafkaEnhancedITSupport.StreamCapture capture = second.startStream(saved);
            capture.awaitAtLeast(2, Duration.ofSeconds(30));
            assertNull(capture.error(), () -> "resume stream failed: " + capture.error());
            assertEquals(Set.of(3L, 4L), ids(capture.nonHeartbeatEvents()),
                    "resume must deliver only messages after the saved offset");
            capture.stop();
        }
    }

    @Test
    @DisplayName("streamRead follows multiple topics with independent offsets")
    void should_stream_read_multiple_topics_at_independent_offsets() throws Throwable {
        String topicA = KafkaEnhancedITSupport.newTopicName();
        String topicB = KafkaEnhancedITSupport.newTopicName();
        TapTable tableA = table(topicA);
        TapTable tableB = table(topicB);
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .topic(topicA).table(tableA).tables(List.of(tableA, tableB)))) {
            assertNoWriteError(it.write(tableA, List.of(insertFor(topicA, row(1L, "a-1", 1D)))));

            KafkaOffset offset = new KafkaOffset();
            offset.setOffset(topicA, 0, 1L);
            offset.setOffset(topicB, 0, 0L);
            KafkaEnhancedITSupport.StreamCapture capture = it.startStream(List.of(topicA, topicB), offset);
            capture.awaitHeartbeat(1, Duration.ofSeconds(10));
            it.produceJson(topicB, null, "{\"op\":\"DML:INSERT\",\"after\":"
                    + "{\"id\":2,\"name\":\"b-2\",\"amount\":2},\"table\":\"" + topicB + "\"}");
            capture.awaitAtLeast(1, Duration.ofSeconds(30));

            List<TapEvent> events = capture.nonHeartbeatEvents();
            assertEquals(1, events.size(), "only the new message on topic B should be delivered: " + events);
            assertEquals(topicB, ((TapInsertRecordEvent) events.get(0)).getTableId());
            KafkaOffset lastOffset = capture.lastOffset();
            assertNotNull(lastOffset);
            assertTrue(lastOffset.containsKey(topicA), "offset must keep the unchanged topic: " + lastOffset);
            assertTrue(lastOffset.containsKey(topicB), "offset must include the topic that changed: " + lastOffset);
            capture.stop();
        }
    }

    @Test
    @DisplayName("timestampToStreamOffset starts after messages older than the requested time")
    void should_timestamp_to_stream_offset_skip_old_messages() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(it.write(List.of(it.insert(row(1L, "old", 1D)))));
            long timestamp = System.currentTimeMillis();
            Thread.sleep(100L);
            assertNoWriteError(it.write(List.of(it.insert(row(2L, "new", 2D)))));

            Object offset = it.timestampToStreamOffset(timestamp);
            assertInstanceOf(KafkaOffset.class, offset, "timestampToStreamOffset must return a KafkaOffset");
            assertTrue(((KafkaOffset) offset).containsKey(it.topic()), "offset must contain the synced topic");

            KafkaEnhancedITSupport.StreamCapture capture = it.startStream(offset);
            capture.awaitAtLeast(1, Duration.ofSeconds(30));
            assertEquals(Set.of(2L), ids(capture.nonHeartbeatEvents()),
                    "records written before the requested timestamp must be skipped");
            capture.stop();
        }
    }

    @Test
    @DisplayName("streamRead rejects null and malformed offsets with a config error")
    void should_reject_null_and_malformed_stream_offset() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            StreamReadConsumer consumer = StreamReadConsumer.create((events, offset) -> {
            });

            TapPdkConfigEx nullOffset = assertThrows(TapPdkConfigEx.class, () -> it.functions().getStreamReadFunction()
                    .streamRead(it.context(), List.of(it.topic()), null, 100, consumer));
            assertTrue(nullOffset.getMessage().contains("streamRead offset is null"), nullOffset.getMessage());

            TapPdkConfigEx badOffset = assertThrows(TapPdkConfigEx.class, () -> it.functions().getStreamReadFunction()
                    .streamRead(it.context(), List.of(it.topic()), Map.of(it.topic(), "not-a-map"), 100, consumer));
            assertTrue(badOffset.getMessage().contains("must be a Map"), badOffset.getMessage());
        }
    }

    @Test
    @DisplayName("ORIGINAL mode exposes partition, offset, timestamp, key, value and headers")
    void should_read_original_mode_record_metadata() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("ORIGINAL").keySerialization("String").valueSerialization("String"))) {
            it.produce(it.topic(), "k1".getBytes(), "v1".getBytes(), 0, 1712345678L,
                    Map.of("trace-id", "abc-123".getBytes()));

            List<TapEvent> readBack = it.readAll(1);
            assertEquals(1, readBack.size());
            TapInsertRecordEvent insert = (TapInsertRecordEvent) readBack.get(0);
            Map<String, Object> after = insert.getAfter();
            assertEquals(0, ((Number) after.get("partition")).intValue());
            assertEquals(0L, ((Number) after.get("offset")).longValue(), "first record on a fresh topic is offset 0");
            assertEquals(1712345678L, ((Number) after.get("timestamp")).longValue(),
                    "record timestamp must be preserved");
            assertEquals("k1", after.get("key"));
            assertEquals("v1", after.get("value"));
            assertNotNull(after.get("timestampType"));
            assertInstanceOf(Collection.class, after.get("headers"));
            assertFalse(((Collection<?>) after.get("headers")).isEmpty(), "headers must be readable");
            assertEquals(1712345678L, insert.getReferenceTime(), "event referenceTime must come from the record");
        }
    }

    @Test
    @DisplayName("queryByAdvanceFilter returns ORIGINAL-mode sample rows")
    void should_query_original_mode_by_advance_filter() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions()
                .table(table).schemaMode("ORIGINAL").keySerialization("String").valueSerialization("String"))) {
            it.produce(it.topic(), "k1".getBytes(), "v1".getBytes(), null, null, null);
            it.produce(it.topic(), "k2".getBytes(), "v2".getBytes(), null, null, null);
            it.produce(it.topic(), "k3".getBytes(), "v3".getBytes(), null, null, null);

            KafkaEnhancedITSupport.FilterQueryResult query = it.query(TapAdvanceFilter.create().limit(2));
            assertNull(query.error, "ORIGINAL mode supports sampling through queryByAdvanceFilter");
            assertEquals(2, query.results.resultSize(), "limit must be respected");
            assertTrue(query.results.getResults().stream().allMatch(row -> row.containsKey("key") && row.containsKey("value")),
                    "sample rows must carry the Kafka metadata columns: " + query.results.getResults());
        }
    }

    @Test
    @DisplayName("STANDARD_JSON queryByAdvanceFilter returns samples then reports not supported")
    void should_report_unsupported_advance_filter_in_standard_json_mode() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(it.write(List.of(
                    it.insert(row(1L, "a", 1D)),
                    it.insert(row(2L, "b", 2D)))));

            KafkaEnhancedITSupport.FilterQueryResult query = it.query(TapAdvanceFilter.create().limit(1));
            assertEquals(1, query.results.resultSize(), "sample rows must still be delivered");
            assertInstanceOf(NotSupportedException.class, query.error,
                    "Kafka is append-only, so advance filtering is explicitly unsupported: " + query.error);
        }
    }

    @Test
    @DisplayName("batchRead accepts the legacy List<Long> offset form")
    void should_batch_read_accept_legacy_list_offset() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            for (long id = 1; id <= 5; id++) {
                assertNoWriteError(it.write(List.of(it.insert(row(id, "row-" + id, id)))));
            }
            List<TapEvent> readBack = it.readAll(List.of(2L), 3, Duration.ofSeconds(30));
            assertEquals(Set.of(3L, 4L, 5L), ids(readBack),
                    "legacy List<Long> offset must keep working for old task state");
        }
    }

    @Test
    @DisplayName("batchRead accepts a timestamp offset and skips older records")
    void should_batch_read_from_timestamp_offset() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(it.write(List.of(it.insert(row(1L, "old", 1D)))));
            long timestamp = System.currentTimeMillis();
            Thread.sleep(100L);
            assertNoWriteError(it.write(List.of(it.insert(row(2L, "new", 2D)))));

            List<TapEvent> readBack = it.readAll(timestamp, 1, Duration.ofSeconds(30));
            assertEquals(Set.of(2L), ids(readBack),
                    "batchRead with a Long offset must resolve it as a timestamp");
        }
    }

    @Test
    @DisplayName("streamRead accepts a Map offset produced by the engine")
    void should_stream_read_accept_map_offset() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(it.write(List.of(
                    it.insert(row(1L, "old", 1D)),
                    it.insert(row(2L, "new", 2D)))));

            Map<String, Map<Integer, Long>> offset = Map.of(it.topic(), Map.of(0, 1L));
            KafkaEnhancedITSupport.StreamCapture capture = it.startStream(offset);
            capture.awaitAtLeast(1, Duration.ofSeconds(30));
            assertEquals(Set.of(2L), ids(capture.nonHeartbeatEvents()),
                    "Map offset must be normalized and resume at offset 1");
            capture.stop();
        }
    }

    @Test
    @DisplayName("a large field is read back without truncation")
    void should_read_large_message() throws Throwable {
        TapTable table = new TapTable(KafkaEnhancedITSupport.newTopicName())
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("payload", "LONGTEXT"));
        String payload = "x".repeat(800_000);
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            assertNoWriteError(it.write(List.of(it.insert(KafkaEnhancedITSupport.row(
                    "id", 1L, "payload", payload)))));
            assertEquals(1, it.batchCount());
            List<TapEvent> readBack = it.readAll(1);
            assertEquals(payload, ((TapInsertRecordEvent) readBack.get(0)).getAfter().get("payload"),
                    "800000-character field must round-trip unchanged");
        }
    }

    private static void assertNoWriteError(io.tapdata.pdk.apis.entity.WriteListResult<?> result) {
        Map<?, ?> errors = result.getErrorMap();
        assertTrue(null == errors || errors.isEmpty(), "write should not produce errors: " + errors);
    }

    private static Map<Long, Map<String, Object>> rowsById(List<TapEvent> events) {
        return events.stream()
                .filter(TapInsertRecordEvent.class::isInstance)
                .map(TapInsertRecordEvent.class::cast)
                .collect(Collectors.toMap(
                        event -> ((Number) event.getAfter().get("id")).longValue(),
                        TapInsertRecordEvent::getAfter,
                        (left, right) -> left));
    }

    private static Set<Long> ids(List<TapEvent> events) {
        Set<Long> ids = new HashSet<>();
        for (TapEvent event : events) {
            Map<String, Object> data = null;
            if (event instanceof TapInsertRecordEvent) {
                data = ((TapInsertRecordEvent) event).getAfter();
            } else if (event instanceof TapUpdateRecordEvent) {
                data = ((TapUpdateRecordEvent) event).getAfter();
            } else if (event instanceof TapDeleteRecordEvent) {
                data = ((TapDeleteRecordEvent) event).getBefore();
            }
            if (null != data && data.get("id") instanceof Number) {
                ids.add(((Number) data.get("id")).longValue());
            }
        }
        return ids;
    }
}
