package io.tapdata.it.numberrule;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.it.UnderTest;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka Enhanced「Attunity 数值类型输出规则」集成测试。
 *
 * <p>与 MySQL 连接器 IT 同构：真实 Kafka + 真实连接器生命周期，通过
 * <b>目标端 writeRecord 写入、源端 batchRead 回读</b>做端到端校验，数值文本另用原始字节断言。</p>
 *
 * <p>覆盖需求文档 AC01~AC08 中可在实验室闭环的部分。</p>
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("Kafka Enhanced Attunity numeric output IT")
class AttunityNumberRuleIT {

    private static final Duration READ_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration RAW_TIMEOUT = Duration.ofSeconds(20);

    @AfterAll
    void releaseDbForgeLease() {
        KafkaItSupport.releaseLease();
    }

    // ---------------- 全类型矩阵：写入 → 回读 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC02/AC04/AC05 Attunity 模式下整数/定点/浮点经 writeRecord 写入后由 batchRead 正确回读")
    void should_round_trip_attunity_numeric_matrix() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = numericTable(topic);
        BigDecimal ratio = new BigDecimal("12345678901234567890.123456789012345678");

        List<TapRecordEvent> events = new ArrayList<>();
        for (long id = 1; id <= 20; id++) {
            events.add(insert(topic, KafkaItSupport.row(
                    "id", id,
                    "quantity", new BigDecimal(String.valueOf(id * 7)),
                    "amount", new BigDecimal("123.45"),
                    "fee", new BigDecimal("0.00001"),
                    "ratio", ratio,
                    "score", 1.5D + id,
                    "name", "row-" + id)));
        }

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(events));

            List<TapEvent> readBack = it.readAll(20, READ_TIMEOUT);
            assertEquals(20, readBack.size(), "写入 20 条应能回读 20 条");
            Map<Long, Map<String, Object>> rows = rowsById(readBack);
            assertEquals(20, rows.size());
            for (long id = 1; id <= 20; id++) {
                Map<String, Object> row = rows.get(id);
                assertNotNull(row, "缺少 id=" + id + " 的回读记录");
                assertStringValue(row, "quantity", String.valueOf(id * 7));
                assertStringValue(row, "amount", "123.4500");
                assertStringValue(row, "fee", "0.00001");
                assertStringValue(row, "ratio", "12345678901234567890.123456789012345678");
                assertStringValue(row, "name", "row-" + id);
                assertInstanceOf(Number.class, row.get("score"), "浮点列应保持数字");
            }

            String raw = firstRawText(it);
            assertTrue(raw.contains("\"quantity\":\"7\""), "定点列必须是带引号的定点文本：" + raw);
            assertTrue(raw.contains("\"amount\":\"123.4500\""), raw);
            assertFalse(raw.contains("E-"), "不得出现科学计数法：" + raw);
        }
    }

    // ---------------- AC01 默认规则 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC01 默认规则下定点列仍为 JSON 数字，改造前后行为一致")
    void should_keep_default_numeric_output_for_existing_tasks() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = numericTable(topic);

        List<TapRecordEvent> events = new ArrayList<>();
        for (long id = 1; id <= 5; id++) {
            events.add(insert(topic, KafkaItSupport.row(
                    "id", id,
                    "quantity", new BigDecimal(String.valueOf(id * 7)),
                    "amount", new BigDecimal("123.45"),
                    "fee", new BigDecimal("0.00001"),
                    "ratio", new BigDecimal("1.5"),
                    "score", 1.5D,
                    "name", "row-" + id)));
        }

        try (KafkaItSupport it = KafkaItSupport.start("DEFAULT", table)) {
            assertNoError(it.write(events));

            Map<Long, Map<String, Object>> rows = rowsById(it.readAll(5, READ_TIMEOUT));
            assertEquals(5, rows.size());
            for (long id = 1; id <= 5; id++) {
                Map<String, Object> row = rows.get(id);
                assertInstanceOf(Number.class, row.get("quantity"), "默认规则下定点列应为数字");
                assertInstanceOf(Number.class, row.get("amount"), "默认规则下金额应为数字");
            }

            String raw = firstRawText(it);
            assertTrue(raw.contains("\"quantity\":7"), "默认规则下不应加引号：" + raw);
        }
    }

    // ---------------- AC03 整数边界 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC03 2^53+1 与 BIGINT 最大值逐位一致，不经浮点中转")
    void should_preserve_integer_boundaries() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("tiny", "UINT1").pureDataType("tinyint").precision(3).scale(0))
                .add(new TapField("small", "SMALLINT").pureDataType("smallint").precision(5).scale(0))
                .add(new TapField("int_value", "INTEGER").pureDataType("int").precision(10).scale(0))
                .add(new TapField("big", "LONG").pureDataType("bigint").precision(19).scale(0));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(
                    insert(topic, KafkaItSupport.row("id", 9007199254740993L,
                            "tiny", 255, "small", 32767, "int_value", Integer.MAX_VALUE, "big", Long.MAX_VALUE)),
                    insert(topic, KafkaItSupport.row("id", 0L,
                            "tiny", 0, "small", -32768, "int_value", Integer.MIN_VALUE, "big", Long.MIN_VALUE)))));

            List<TapEvent> readBack = it.readAll(2, READ_TIMEOUT);
            assertEquals(2, readBack.size());
            Map<Long, Map<String, Object>> rows = rowsById(readBack);
            assertEquals(9007199254740993L, ((Number) rows.get(9007199254740993L).get("id")).longValue());
            assertEquals(255, ((Number) rows.get(9007199254740993L).get("tiny")).intValue());
            assertEquals(32767, ((Number) rows.get(9007199254740993L).get("small")).intValue());
            assertEquals(Integer.MAX_VALUE, ((Number) rows.get(9007199254740993L).get("int_value")).intValue());
            assertEquals(Long.MAX_VALUE, ((Number) rows.get(9007199254740993L).get("big")).longValue());
            assertEquals(-32768, ((Number) rows.get(0L).get("small")).intValue());
            assertEquals(Integer.MIN_VALUE, ((Number) rows.get(0L).get("int_value")).intValue());
            assertEquals(Long.MIN_VALUE, ((Number) rows.get(0L).get("big")).longValue());

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(2, RAW_TIMEOUT);
            assertTrue(raw.size() >= 2);
            String all = KafkaItSupport.text(raw.get(0)) + KafkaItSupport.text(raw.get(1));
            assertTrue(all.contains("\"id\":9007199254740993"), "2^53+1 必须逐位一致：" + all);
            assertTrue(all.contains("\"big\":9223372036854775807"), all);
            assertTrue(all.contains("\"big\":-9223372036854775808"), all);
            assertTrue(all.contains("\"tiny\":255"), all);
            assertTrue(all.contains("\"int_value\":2147483647"), all);
        }
    }

    // ---------------- AC06 Key / 分区不变 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC06 定点主键：消息体转字符串，Key 仍按原始值计算")
    void should_preserve_key_and_partition_for_decimal_primary_key() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("order_no", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0)
                        .primaryKeyPos(1))
                .add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row(
                    "order_no", new BigDecimal("42"),
                    "amount", new BigDecimal("123.45"))))));

            List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(1, RAW_TIMEOUT);
            assertEquals(1, raw.size());
            assertEquals(0, raw.get(0).partition(), "单分区 topic 路由到 0");
            assertEquals("{\"order_no\":42}", KafkaItSupport.keyText(raw.get(0)), "Key 必须由原始值计算");
            assertTrue(KafkaItSupport.text(raw.get(0)).contains("\"order_no\":\"42\""), "消息体应为字符串");

            Map<String, Object> row = ((TapInsertRecordEvent) it.readAll(1, READ_TIMEOUT).get(0)).getAfter();
            assertStringValue(row, "order_no", "42");
            assertStringValue(row, "amount", "123.4500");
        }
    }

    // ---------------- AC07 无法转换则拒绝 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC07 需要舍入的记录被拒绝，同批其它记录正常落库")
    void should_reject_unconvertible_rows_and_continue() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            WriteListResult<TapRecordEvent> result = it.write(List.of(
                    insert(topic, KafkaItSupport.row("id", 1L, "quantity", new BigDecimal("42.5"))),
                    insert(topic, KafkaItSupport.row("id", 2L, "quantity", new BigDecimal("42")))));

            Map<TapRecordEvent, Throwable> errors = result.getErrorMap();
            assertNotNull(errors, "应记录被拒绝的记录");
            assertEquals(1, errors.size(), "只拒绝无法转换的那一条");
            Throwable error = errors.values().iterator().next();
            assertTrue(error.getMessage().contains("rounding_required"), error.getMessage());
            assertFalse(error.getMessage().contains("42.5"), "错误信息不得包含业务原值");

            List<TapEvent> readBack = it.readAll(1, READ_TIMEOUT);
            assertEquals(1, readBack.size(), "被拒绝的记录不得写入 Kafka");
            Map<String, Object> row = ((TapInsertRecordEvent) readBack.get(0)).getAfter();
            assertEquals(2L, ((Number) row.get("id")).longValue());
            assertStringValue(row, "quantity", "42");
        }
    }

    // ---------------- AC06 INSERT / UPDATE / DELETE 回读 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC06 INSERT/UPDATE/DELETE 的 before/after 均按同一规则回读")
    void should_round_trip_insert_update_delete() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(
                    insert(topic, KafkaItSupport.row("id", 1L, "quantity", new BigDecimal("42"))),
                    TapUpdateRecordEvent.create().table(topic)
                            .before(KafkaItSupport.row("id", 2L, "quantity", new BigDecimal("41")))
                            .after(KafkaItSupport.row("id", 2L, "quantity", new BigDecimal("42"))),
                    TapDeleteRecordEvent.create().table(topic)
                            .before(KafkaItSupport.row("id", 3L, "quantity", new BigDecimal("42"))))));

            List<TapEvent> readBack = it.readAll(3, READ_TIMEOUT);
            assertEquals(3, readBack.size());

            assertInstanceOf(TapInsertRecordEvent.class, readBack.get(0));
            assertStringValue(((TapInsertRecordEvent) readBack.get(0)).getAfter(), "quantity", "42");

            assertInstanceOf(TapUpdateRecordEvent.class, readBack.get(1));
            TapUpdateRecordEvent update = (TapUpdateRecordEvent) readBack.get(1);
            assertStringValue(update.getBefore(), "quantity", "41");
            assertStringValue(update.getAfter(), "quantity", "42");

            assertInstanceOf(TapDeleteRecordEvent.class, readBack.get(2));
            assertStringValue(((TapDeleteRecordEvent) readBack.get(2)).getBefore(), "quantity", "42");
        }
    }

    // ---------------- AC01/AC08 规则切换 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC08 切换规则后历史消息不重写，新消息按 Attunity 输出")
    void should_keep_history_when_switching_rule() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));

        try (KafkaItSupport it = KafkaItSupport.start("DEFAULT", table, true)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row("id", 1L, "quantity", new BigDecimal("42"))))));
        }
        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row("id", 2L, "quantity", new BigDecimal("42"))))));

            List<TapEvent> readBack = it.readAll(2, READ_TIMEOUT);
            assertEquals(2, readBack.size(), "历史消息与新消息都应可回读");
            Map<String, Object> historical = ((TapInsertRecordEvent) readBack.get(0)).getAfter();
            Map<String, Object> current = ((TapInsertRecordEvent) readBack.get(1)).getAfter();
            assertInstanceOf(Number.class, historical.get("quantity"), "切换前的历史消息应保持数字");
            assertStringValue(current, "quantity", "42");
        }
    }

    // ---------------- AC02 同值异型 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC02 同值异型：BIGINT 42、DECIMAL(19,0) 42、VARCHAR \"0042\" 分别回读")
    void should_keep_same_value_different_types() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("order_no", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0))
                .add(new TapField("code", "VARCHAR(64)").pureDataType("varchar"));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row(
                    "order_no", 42L,
                    "quantity", new BigDecimal("42"),
                    "code", "0042")))));

            Map<String, Object> row = ((TapInsertRecordEvent) it.readAll(1, READ_TIMEOUT).get(0)).getAfter();
            assertEquals(42L, ((Number) row.get("order_no")).longValue(), "BIGINT 必须保持数字");
            assertStringValue(row, "quantity", "42");
            assertStringValue(row, "code", "0042");

            String raw = firstRawText(it);
            assertTrue(raw.contains("\"order_no\":42"), raw);
            assertTrue(raw.contains("\"quantity\":\"42\""), raw);
            assertTrue(raw.contains("\"code\":\"0042\""), raw);
        }
    }

    // ---------------- AC04 极值与负数 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC04 负数、0、DECIMAL(38,38)、金额边界全部回读为定点字符串")
    void should_handle_extreme_and_negative_decimals() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0))
                .add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4))
                .add(new TapField("tiny", "NUMBER(38,38)").pureDataType("decimal").precision(38).scale(38))
                .add(new TapField("scale8", "NUMBER(18,8)").pureDataType("decimal").precision(18).scale(8))
                .add(new TapField("small_amount", "NUMBER(10,4)").pureDataType("smallmoney").precision(10).scale(4));

        String tinyValue = "0.12345678901234567890123456789012345678";
        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(
                    insert(topic, KafkaItSupport.row("id", 1L,
                            "quantity", new BigDecimal("-42"),
                            "amount", new BigDecimal("-123.45"),
                            "tiny", new BigDecimal("-" + tinyValue),
                            "scale8", new BigDecimal("-0.00000001"),
                            "small_amount", new BigDecimal("-214748.3647"))),
                    insert(topic, KafkaItSupport.row("id", 2L,
                            "quantity", BigDecimal.ZERO,
                            "amount", BigDecimal.ZERO,
                            "tiny", new BigDecimal("0.00000000000000000000000000000000000000"),
                            "scale8", new BigDecimal("0.00000001"),
                            "small_amount", new BigDecimal("214748.3647"))),
                    insert(topic, KafkaItSupport.row("id", 3L,
                            "amount", new BigDecimal("922337203685477.5807"),
                            "small_amount", new BigDecimal("-214748.3647"))),
                    insert(topic, KafkaItSupport.row("id", 4L,
                            "amount", new BigDecimal("-922337203685477.5807"))))));

            Map<Long, Map<String, Object>> rows = rowsById(it.readAll(4, READ_TIMEOUT));
            assertEquals(4, rows.size());
            assertEquals("-42", rows.get(1L).get("quantity"));
            assertEquals("-123.4500", rows.get(1L).get("amount"));
            assertEquals("-" + tinyValue, rows.get(1L).get("tiny"));
            assertEquals("-0.00000001", rows.get(1L).get("scale8"));
            assertEquals("-214748.3647", rows.get(1L).get("small_amount"));
            assertEquals("0.0000", rows.get(2L).get("amount"));
            assertEquals("0.00000000000000000000000000000000000000", rows.get(2L).get("tiny"));
            assertEquals("0.00000001", rows.get(2L).get("scale8"));
            assertEquals("922337203685477.5807", rows.get(3L).get("amount"));
            assertEquals("-922337203685477.5807", rows.get(4L).get("amount"));

            String raw = firstRawText(it);
            assertTrue(raw.contains("\"-123.4500\""), raw);
            assertFalse(raw.contains("E-"), "不得出现科学计数法：" + raw);
        }
    }

    // ---------------- AC05 BIT / 浮点 / 空值 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC05 BIT 保持布尔，REAL/FLOAT 保持数字语义")
    void should_keep_bit_and_float_semantics() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("flag", "BOOLEAN").pureDataType("bit"))
                .add(new TapField("score", "DOUBLE").pureDataType("float"))
                .add(new TapField("ratio", "FLOAT").pureDataType("real"));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(
                    insert(topic, KafkaItSupport.row("id", 1L,
                            "flag", Boolean.TRUE,
                            "score", 2.718281828459045D,
                            "ratio", 1.1F)),
                    insert(topic, KafkaItSupport.row("id", 2L,
                            "flag", Boolean.FALSE,
                            "score", -2.718281828459045D,
                            "ratio", -1.1F)),
                    insert(topic, KafkaItSupport.row("id", 3L,
                            "flag", Boolean.TRUE,
                            "score", Double.MIN_VALUE,
                            "ratio", Float.MIN_VALUE)))));

            Map<Long, Map<String, Object>> rows = rowsById(it.readAll(3, READ_TIMEOUT));
            assertEquals(3, rows.size());
            assertEquals(Boolean.TRUE, rows.get(1L).get("flag"));
            assertInstanceOf(Number.class, rows.get(1L).get("score"));
            assertEquals(2.718281828459D, ((Number) rows.get(1L).get("score")).doubleValue(), 0.0D,
                    "FLOAT 按 14 位有效数字输出");
            assertInstanceOf(Number.class, rows.get(1L).get("ratio"));
            assertEquals(1.1D, ((Number) rows.get(1L).get("ratio")).doubleValue(), 0.000001D);
            assertEquals(Boolean.FALSE, rows.get(2L).get("flag"));
            assertEquals(-2.718281828459D, ((Number) rows.get(2L).get("score")).doubleValue(), 0.0D);
            assertEquals(-1.1D, ((Number) rows.get(2L).get("ratio")).doubleValue(), 0.000001D);
            assertEquals(Double.MIN_VALUE, ((Number) rows.get(3L).get("score")).doubleValue(), 0.0D);

            String raw = firstRawText(it);
            assertTrue(raw.contains("\"flag\":true"), raw);
            assertTrue(raw.contains("\"score\":2.718281828459"), "REAL8 输出 14 位有效数字：" + raw);
            assertTrue(raw.contains("\"ratio\":1.1"), raw);
        }
    }

    // ---------------- AC07 四类拒绝原因 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @DisplayName("AC07 缺元数据/类型冲突/需舍入/超精度四类记录全部被拒绝且不落库")
    void should_reject_all_unconvertible_cases() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("bad_meta", "NUMBER").pureDataType("decimal").precision(19))
                .add(new TapField("bad_type", "NUMBER(18,4)").pureDataType("decimal").precision(18).scale(4))
                .add(new TapField("bad_round", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0))
                .add(new TapField("bad_over", "NUMBER(5,2)").pureDataType("decimal").precision(5).scale(2));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            WriteListResult<TapRecordEvent> result = it.write(List.of(
                    insert(topic, KafkaItSupport.row("id", 1L, "bad_meta", new BigDecimal("1"))),
                    insert(topic, KafkaItSupport.row("id", 2L, "bad_type", "not-a-number")),
                    insert(topic, KafkaItSupport.row("id", 3L, "bad_round", new BigDecimal("42.5"))),
                    insert(topic, KafkaItSupport.row("id", 4L, "bad_over", new BigDecimal("12345.67")))));

            Map<TapRecordEvent, Throwable> errors = result.getErrorMap();
            assertNotNull(errors);
            assertEquals(4, errors.size(), "四条非法记录都应被拒绝");
            java.util.Set<String> reasons = new java.util.HashSet<>();
            for (Throwable error : errors.values()) {
                assertTrue(error.getMessage().contains("task=it-task"), error.getMessage());
                int index = error.getMessage().indexOf("reason=");
                reasons.add(error.getMessage().substring(index + "reason=".length()).trim());
            }
            assertEquals(java.util.Set.of("metadata_missing", "type_conflict", "rounding_required", "precision_overflow"),
                    reasons);

            assertEquals(0, it.readRaw(1, Duration.ofSeconds(2)).size(), "被拒绝的记录不得写入 Kafka");

            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row(
                    "id", 5L, "bad_type", new BigDecimal("1.2345"))))));
            Map<String, Object> valid = ((TapInsertRecordEvent) it.readAll(1, READ_TIMEOUT).get(0)).getAfter();
            assertEquals(5L, ((Number) valid.get("id")).longValue());
            assertStringValue(valid, "bad_type", "1.2345");
        }
    }

    // ---------------- AC01/AC06 结构与跨表同名 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @DisplayName("AC01/AC06 开关只改变数值字段类型，消息结构、Key 与分区不变")
    void should_keep_envelope_structure_between_modes() throws Throwable {
        String topicDefault = KafkaItSupport.newTopicName();
        String topicAttunity = KafkaItSupport.newTopicName();
        TapTable defaultTable = keyTable(topicDefault);
        TapTable attunityTable = keyTable(topicAttunity);

        ConsumerRecord<byte[], byte[]> left;
        try (KafkaItSupport it = KafkaItSupport.start("DEFAULT", defaultTable)) {
            assertNoError(it.write(List.of(insert(topicDefault, KafkaItSupport.row(
                    "order_no", new BigDecimal("42"), "amount", new BigDecimal("123.45"))))));
            left = it.readRaw(1, RAW_TIMEOUT).get(0);
        }
        ConsumerRecord<byte[], byte[]> right;
        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", attunityTable)) {
            assertNoError(it.write(List.of(insert(topicAttunity, KafkaItSupport.row(
                    "order_no", new BigDecimal("42"), "amount", new BigDecimal("123.45"))))));
            right = it.readRaw(1, RAW_TIMEOUT).get(0);
        }

        com.alibaba.fastjson.JSONObject leftJson = com.alibaba.fastjson.JSON.parseObject(KafkaItSupport.text(left));
        com.alibaba.fastjson.JSONObject rightJson = com.alibaba.fastjson.JSON.parseObject(KafkaItSupport.text(right));

        assertEquals(leftJson.keySet(), rightJson.keySet(), "消息外层字段必须一致");
        assertEquals(leftJson.getJSONObject("after").keySet(), rightJson.getJSONObject("after").keySet(),
                "业务字段集合必须一致");
        assertEquals(topicDefault, leftJson.get("table"));
        assertEquals(topicAttunity, rightJson.get("table"));
        assertEquals(KafkaItSupport.keyText(left), KafkaItSupport.keyText(right), "Key 不得因规则改变");
        assertEquals("{\"order_no\":42}", KafkaItSupport.keyText(left));
        assertEquals(left.partition(), right.partition(), "分区路由不得因规则改变");

        assertInstanceOf(Number.class, leftJson.getJSONObject("after").get("order_no"));
        assertStringValue(rightJson.getJSONObject("after"), "order_no", "42");
        assertInstanceOf(Number.class, leftJson.getJSONObject("after").get("amount"));
        assertStringValue(rightJson.getJSONObject("after"), "amount", "123.4500");
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC08 任务重启后规则保持一致（同一行输出相同）")
    void should_keep_rule_stable_after_restart() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = simpleTable(topic);

        String first;
        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table, true)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row("id", 1L, "quantity", new BigDecimal("42"))))));
            first = KafkaItSupport.text(it.readRaw(1, RAW_TIMEOUT).get(0));
        }

        String second;
        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row("id", 1L, "quantity", new BigDecimal("42"))))));
            List<TapEvent> history = it.readAll(2, READ_TIMEOUT);
            assertEquals(2, history.size(), "重启后历史消息应仍可回读");
            second = KafkaItSupport.text(it.readRaw(2, RAW_TIMEOUT).get(1));
        }

        com.alibaba.fastjson.JSONObject firstJson = com.alibaba.fastjson.JSON.parseObject(first);
        com.alibaba.fastjson.JSONObject secondJson = com.alibaba.fastjson.JSON.parseObject(second);
        assertEquals(firstJson.getJSONObject("after"), secondJson.getJSONObject("after"),
                "重启后同一行输出必须一致");
        assertStringValue(secondJson.getJSONObject("after"), "quantity", "42");
    }

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @UnderTest(value = "batchRead", requiresVerifier = false)
    @DisplayName("AC02 跨表同名字段按各自模型输出不同类型")
    void should_handle_cross_table_same_field_name() throws Throwable {
        String decimalTopic = KafkaItSupport.newTopicName();
        String integerTopic = KafkaItSupport.newTopicName();
        TapTable decimalTable = new TapTable(decimalTopic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("amount", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));
        TapTable integerTable = new TapTable(integerTopic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("amount", "LONG").pureDataType("bigint").precision(19).scale(0));

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", decimalTable)) {
            assertNoError(it.write(List.of(insert(decimalTopic, KafkaItSupport.row("id", 1L, "amount", new BigDecimal("42"))))));
            assertStringValue(((TapInsertRecordEvent) it.readAll(1, READ_TIMEOUT).get(0)).getAfter(), "amount", "42");
        }
        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", integerTable)) {
            assertNoError(it.write(List.of(insert(integerTopic, KafkaItSupport.row("id", 1L, "amount", 42L)))));
            Map<String, Object> row = ((TapInsertRecordEvent) it.readAll(1, READ_TIMEOUT).get(0)).getAfter();
            assertInstanceOf(Number.class, row.get("amount"), "同名字段的 BIGINT 列必须保持数字");
        }
    }

    // ---------------- 规则记录可查询 ----------------

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = false)
    @DisplayName("规则匹配记录按表/模型输出，可通过日志查询")
    void should_expose_rule_record() throws Throwable {
        String topic = KafkaItSupport.newTopicName();
        TapTable table = simpleTable(topic);
        RecordingLog log = new RecordingLog();

        try (KafkaItSupport it = KafkaItSupport.start("ATTUNITY", table, false, log)) {
            assertNoError(it.write(List.of(insert(topic, KafkaItSupport.row("id", 1L, "quantity", new BigDecimal("42"))))));
        }

        assertTrue(log.contains("[attunity-number-rule]"), "缺少规则记录前缀：" + log.lines());
        assertTrue(log.contains("task=it-task"), "规则记录缺少任务标识：" + log.lines());
        assertTrue(log.contains("\"table\":\"" + topic + "\""), "规则记录缺少表：" + log.lines());
        assertTrue(log.contains("\"field\":\"quantity\""), "规则记录缺少字段：" + log.lines());
        assertTrue(log.contains("\"action\":\"STRING\""), "规则记录缺少动作：" + log.lines());
    }

    // ---------------- 工具 ----------------

    private static TapTable simpleTable(String topic) {
        return new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));
    }

    private static TapTable keyTable(String topic) {
        return new TapTable(topic)
                .add(new TapField("order_no", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0)
                        .primaryKeyPos(1))
                .add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4));
    }

    private static TapTable numericTable(String topic) {
        return new TapTable(topic)
                .add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0).primaryKeyPos(1))
                .add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0))
                .add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4))
                .add(new TapField("fee", "NUMBER(18,5)").pureDataType("decimal").precision(18).scale(5))
                .add(new TapField("ratio", "NUMBER(38,18)").pureDataType("decimal").precision(38).scale(18))
                .add(new TapField("score", "DOUBLE").pureDataType("float"))
                .add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));
    }

    private static TapInsertRecordEvent insert(String topic, Map<String, Object> row) {
        return TapInsertRecordEvent.create().table(topic).after(row);
    }

    private static Map<Long, Map<String, Object>> rowsById(List<TapEvent> events) {
        Map<Long, Map<String, Object>> rows = new LinkedHashMap<>();
        for (TapEvent event : events) {
            if (event instanceof TapInsertRecordEvent) {
                Map<String, Object> after = ((TapInsertRecordEvent) event).getAfter();
                rows.put(((Number) after.get("id")).longValue(), after);
            }
        }
        return rows;
    }

    private static String firstRawText(KafkaItSupport it) {
        List<ConsumerRecord<byte[], byte[]>> raw = it.readRaw(1, RAW_TIMEOUT);
        assertFalse(raw.isEmpty(), "应至少写入 1 条消息");
        return KafkaItSupport.text(raw.get(0));
    }

    private static void assertStringValue(Map<String, Object> row, String field, String expected) {
        Object value = row.get(field);
        assertInstanceOf(String.class, value, "字段 " + field + " 应为字符串，实际：" + value);
        assertEquals(expected, value, "字段 " + field + " 文本不一致");
    }

    private static void assertNoError(WriteListResult<TapRecordEvent> result) {
        Map<TapRecordEvent, Throwable> errors = result.getErrorMap();
        assertTrue(null == errors || errors.isEmpty(), "写入不应产生错误：" + errors);
    }
}
