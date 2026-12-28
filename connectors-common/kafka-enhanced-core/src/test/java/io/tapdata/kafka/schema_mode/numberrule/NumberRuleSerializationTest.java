package io.tapdata.kafka.schema_mode.numberrule;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.kafka.serialization.StandardSerializer;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 线级验证：转换后的事件经 StandardSerializer 序列化，直接断言 JSON 原始文本。
 * 覆盖 AC02（同值异型）、AC03（整数边界）、AC04（定点/金额）。
 */
class NumberRuleSerializationTest {

    private final NumberRuleService service = new NumberRuleService(true, new TestLog());

    private static TapTable table() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0));
        table.add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));
        table.add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4));
        table.add(new TapField("score", "DOUBLE").pureDataType("float"));
        table.add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));
        return table;
    }

    private String serialize(TapTable table, TapEvent event) {
        TapEvent converted = service.apply(table, event);
        return new String(new StandardSerializer().serialize("orders", converted), StandardCharsets.UTF_8);
    }

    @Test
    void shouldWriteDecimalAsStringAndIntegerAsNumber() {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", 42L);
        after.put("quantity", new BigDecimal("42"));
        after.put("amount", new BigDecimal("123.45"));
        after.put("name", "0042");
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String json = serialize(table(), event);

        assertTrue(json.contains("\"quantity\":\"42\""), "DECIMAL 输出带引号：" + json);
        assertTrue(json.contains("\"amount\":\"123.4500\""), "MONEY 补零到 4 位：" + json);
        assertTrue(json.contains("\"id\":42"), "BIGINT 保持数字：" + json);
        assertTrue(json.contains("\"name\":\"0042\""), "数字形态文本保持字符串：" + json);
    }

    @Test
    void shouldKeepDefaultOutputUnchanged() {
        NumberRuleService disabled = new NumberRuleService(false, new TestLog());
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("quantity", new BigDecimal("42"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String json = new String(new StandardSerializer().serialize("orders",
                disabled.apply(table(), event)), StandardCharsets.UTF_8);

        assertTrue(json.contains("\"quantity\":42"), "默认规则下仍为数字：" + json);
    }

    @Test
    void shouldNotLeakScientificNotation() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("fee", "NUMBER(18,5)").pureDataType("decimal").precision(18).scale(5));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("fee", new BigDecimal("0.00001"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String json = serialize(table, event);

        assertTrue(json.contains("\"fee\":\"0.00001\""), "定点文本按 scale 输出：" + json);
        assertFalse(json.contains("E-"), "不得出现科学计数法：" + json);
    }

    @Test
    void shouldPreserveLargeBigintText() {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", 9007199254740993L);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String json = serialize(table(), event);

        assertTrue(json.contains("\"id\":9007199254740993"), "2^53+1 必须逐位一致：" + json);
    }
}
