package io.tapdata.it.kafka;

import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transaction coverage for kafka_enhanced: begin/commit/rollback through the connector functions and
 * visibility checked from a read_committed consumer.
 *
 * <p>Rollback cannot be observed through a read_uncommitted consumer (Kafka keeps aborted records in
 * the log), so the rollback case configures the connector consumer with read_committed via
 * {@code connection.extParams}, which is the same extension point production tasks use.</p>
 */
@DisplayName("Kafka Enhanced transaction IT")
class KafkaEnhancedTransactionIT {
    @AfterAll
    static void releaseKafkaLease() {
        KafkaItSupport.releaseLease();
    }

    private static TapTable table(String topic) {
        return new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));
    }

    private static TapInsertRecordEvent row(String topic, long id, String name) {
        return TapInsertRecordEvent.create().table(topic)
                .after(KafkaEnhancedITSupport.row("id", id, "name", name));
    }

    @Test
    @DisplayName("commitTransaction makes a transactional batch visible")
    void should_commit_transactional_batch() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            it.beginTransaction();
            WriteListResult<io.tapdata.entity.event.dml.TapRecordEvent> result = it.write(List.of(
                    row(it.topic(), 1L, "committed-1"),
                    row(it.topic(), 2L, "committed-2")));
            it.commitTransaction();

            assertTrue(null == result.getErrorMap() || result.getErrorMap().isEmpty(),
                    "transactional write should not produce errors: " + result.getErrorMap());
            assertEquals(2, result.getInsertedCount());
            assertEquals(2, it.readRawCommitted(2, Duration.ofSeconds(15)).size(),
                    "committed records must be visible to a read_committed consumer");
            assertEquals(2, it.readAll(2).size(), "committed records must be readable through the connector");
        }
    }

    @Test
    @DisplayName("rollbackTransaction makes a transactional batch invisible")
    void should_not_expose_rolled_back_writes() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        KafkaEnhancedITSupport.Options options = KafkaEnhancedITSupport.newOptions().table(table)
                .connectionConfig("extParams", List.of(Map.of(
                        "type", "CONSUMER",
                        "key", "isolation.level",
                        "val", "read_committed")));
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(options)) {
            it.beginTransaction();
            it.write(List.of(row(it.topic(), 1L, "rolled-back")));
            it.rollbackTransaction();

            assertEquals(0, it.readRawCommitted(1, Duration.ofSeconds(5)).size(),
                    "aborted records must not be visible to a read_committed consumer");
            assertEquals(0, it.readAll(0, Duration.ofSeconds(3)).size(),
                    "the connector consumer must also honor read_committed");
        }
    }

    @Test
    @DisplayName("a transaction can span multiple writeRecord batches")
    void should_commit_multiple_transactional_batches() throws Throwable {
        TapTable table = table(KafkaEnhancedITSupport.newTopicName());
        try (KafkaEnhancedITSupport it = KafkaEnhancedITSupport.start(KafkaEnhancedITSupport.newOptions().table(table))) {
            it.beginTransaction();
            it.write(List.of(row(it.topic(), 1L, "batch-1")));
            it.write(List.of(
                    row(it.topic(), 2L, "batch-2"),
                    row(it.topic(), 3L, "batch-3")));
            it.commitTransaction();

            assertEquals(3, it.readRawCommitted(3, Duration.ofSeconds(15)).size(),
                    "all writes in the transaction must commit together");
            assertEquals(3, it.readAll(3).size());
        }
    }
}
