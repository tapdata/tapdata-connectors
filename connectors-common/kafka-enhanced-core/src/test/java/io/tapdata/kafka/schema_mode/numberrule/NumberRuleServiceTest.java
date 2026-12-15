package io.tapdata.kafka.schema_mode.numberrule;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class NumberRuleServiceTest {

    private final NumberRuleService service = new NumberRuleService(true, new TestLog());

    private static TapTable orders() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0));
        table.add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));
        table.add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4));
        table.add(new TapField("ratio", "NUMBER(38,18)").pureDataType("decimal").precision(38).scale(18));
        table.add(new TapField("score", "DOUBLE").pureDataType("float"));
        table.add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));
        return table;
    }

    private static Map<String, Object> single(String key, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(key, value);
        return row;
    }

    private static Map<String, Object> row() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 42L);
        row.put("quantity", new BigDecimal("42"));
        row.put("amount", new BigDecimal("123.45"));
        row.put("name", "0042");
        return row;
    }

    @Test
    void shouldConvertDecimalAndKeepIntegersUntouched() {
        TapTable table = orders();
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(row());

        TapEvent converted = service.apply(table, event);

        assertNotSame(event, converted);
        Map<String, Object> after = ((TapInsertRecordEvent) converted).getAfter();
        assertEquals("42", after.get("quantity"), "DECIMAL(19,0) 必须输出为字符串");
        assertEquals("123.4500", after.get("amount"), "MONEY 按 4 位定点补零");
        assertEquals(42L, after.get("id"), "整数保持原类型");
        assertEquals("0042", after.get("name"), "文本保持原样");
    }

    @Test
    void shouldNotMutateOriginalEvent() {
        TapTable table = orders();
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(row());

        service.apply(table, event);

        assertEquals(new BigDecimal("42"), event.getAfter().get("quantity"));
        assertEquals(new BigDecimal("123.45"), event.getAfter().get("amount"));
    }

    @Test
    void shouldKeepNullAndMissingFields() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", 1L);
        after.put("amount", null);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        TapEvent converted = service.apply(table, event);

        Map<String, Object> result = ((TapInsertRecordEvent) converted).getAfter();
        assertTrue(result.containsKey("amount"), "显式 null 字段保留");
        assertNull(result.get("amount"));
        assertFalse(result.containsKey("quantity"), "缺失字段不得补 null");
        assertFalse(result.containsKey("ratio"), "缺失字段不得补 null");
    }

    @Test
    void shouldReturnSameEventWhenNothingToConvert() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", 42L);
        after.put("name", "plain");
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        assertSame(event, service.apply(table, event), "无金额/浮点等数值规则字段时不应拷贝事件");
    }

    @Test
    void shouldDoNothingWhenDisabled() {
        NumberRuleService disabled = new NumberRuleService(false, new TestLog());
        TapTable table = orders();
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(row());

        assertSame(event, disabled.apply(table, event), "默认规则下必须零改动");
    }

    @Test
    void shouldConvertUpdateBeforeAndAfter() {
        TapTable table = orders();
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("quantity", new BigDecimal("41"));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("quantity", new BigDecimal("42"));
        TapUpdateRecordEvent event = TapUpdateRecordEvent.create().table("orders").before(before).after(after);

        TapUpdateRecordEvent converted = (TapUpdateRecordEvent) service.apply(table, event);

        assertEquals("41", converted.getBefore().get("quantity"));
        assertEquals("42", converted.getAfter().get("quantity"));
        assertEquals(new BigDecimal("41"), before.get("quantity"));
    }

    @Test
    void shouldConvertDeleteBefore() {
        TapTable table = orders();
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("quantity", new BigDecimal("42"));
        TapDeleteRecordEvent event = TapDeleteRecordEvent.create().table("orders").before(before);

        TapDeleteRecordEvent converted = (TapDeleteRecordEvent) service.apply(table, event);

        assertEquals("42", converted.getBefore().get("quantity"));
    }

    @Test
    void shouldKeepSmallDecimalWithoutScientificNotation() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("ratio7", "NUMBER(18,7)").pureDataType("decimal").precision(18).scale(7));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("ratio7", new BigDecimal("0.0000001"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String value = (String) ((TapInsertRecordEvent) service.apply(table, event)).getAfter().get("ratio7");

        assertEquals("0.0000001", value);
        assertFalse(value.contains("E"));
    }

    @Test
    void shouldPreserveHighPrecision() {
        TapTable table = orders();
        BigDecimal value = new BigDecimal("12345678901234567890.123456789012345678");
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("ratio", value);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String result = (String) ((TapInsertRecordEvent) service.apply(table, event)).getAfter().get("ratio");

        assertEquals("12345678901234567890.123456789012345678", result);
    }

    @Test
    void shouldPadZeroForIntegerSourceWithoutScale() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("amount", new BigDecimal("0"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String result = (String) ((TapInsertRecordEvent) service.apply(table, event)).getAfter().get("amount");

        assertEquals("0.0000", result);
    }

    @Test
    void shouldRejectWhenRoundingRequired() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("quantity", new BigDecimal("42.5"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class, () -> service.apply(table, event));

        assertEquals("rounding_required", ex.getReason());
        assertEquals("quantity", ex.getFieldName());
        assertFalse(ex.getMessage().contains("42.5"), "异常信息不得包含业务原值");
    }

    @Test
    void shouldRejectTypeConflict() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("quantity", "42");
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class, () -> service.apply(table, event));

        assertEquals("type_conflict", ex.getReason());
    }

    @Test
    void shouldRejectFloatValue() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("amount", 123.45D);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class, () -> service.apply(table, event));

        assertEquals("type_conflict", ex.getReason());
    }

    @Test
    void shouldRejectPrecisionOverflow() {
        TapTable table = new TapTable("narrow");
        table.add(new TapField("amount", "NUMBER(5,2)").pureDataType("decimal").precision(5).scale(2));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("amount", new BigDecimal("12345.67"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("narrow").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class, () -> service.apply(table, event));

        assertEquals("precision_overflow", ex.getReason());
    }

    @Test
    void shouldRejectWhenMetadataMissing() {
        TapTable table = new TapTable("broken");
        table.add(new TapField("amount", "NUMBER").pureDataType("decimal").precision(19));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("amount", BigDecimal.ONE);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("broken").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class, () -> service.apply(table, event));

        assertEquals("metadata_missing", ex.getReason());
    }

    @Test
    void shouldConvertNegativeDecimalsAndMoney() {
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("quantity", new BigDecimal("-42"));
        after.put("amount", new BigDecimal("-123.45"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        Map<String, Object> result = ((TapInsertRecordEvent) service.apply(table, event)).getAfter();

        assertEquals("-42", result.get("quantity"));
        assertEquals("-123.4500", result.get("amount"));
    }

    @Test
    void shouldKeepDecimal38Scale38Text() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("tiny", "NUMBER(38,38)").pureDataType("decimal").precision(38).scale(38));
        BigDecimal value = new BigDecimal("0.12345678901234567890123456789012345678");
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("tiny", value);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String result = (String) ((TapInsertRecordEvent) service.apply(table, event)).getAfter().get("tiny");

        assertEquals("0.12345678901234567890123456789012345678", result);
    }

    @Test
    void shouldKeepUnsignedTinyintAndBitUntouched() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("c_tinyint", "UINT1").pureDataType("tinyint").precision(3).scale(0));
        table.add(new TapField("c_bit", "BOOLEAN").pureDataType("bit"));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("c_tinyint", 255);
        after.put("c_bit", Boolean.TRUE);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        assertSame(event, service.apply(table, event), "整数与布尔不应触发转换");
    }

    @Test
    void shouldFallbackMoneyMetadataWhenMissing() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("amount", "NUMBER").pureDataType("money"));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("amount", new BigDecimal("123.45"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        String result = (String) ((TapInsertRecordEvent) service.apply(table, event)).getAfter().get("amount");

        assertEquals("123.4500", result);
    }

    @Test
    void shouldRejectWhenPureDataTypeMissing() {
        TapTable table = new TapTable("legacy");
        table.add(new TapField("amount", "NUMBER(19,0)").precision(19).scale(0));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("amount", new BigDecimal("42"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("legacy").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class,
                () -> service.apply(table, event));

        assertEquals("metadata_missing", ex.getReason());
    }

    @Test
    void shouldCarryTaskIdInViolation() {
        NumberRuleService withTask = new NumberRuleService(true, new TestLog(), "task-42");
        TapTable table = orders();
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("quantity", new BigDecimal("42.5"));
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(after);

        NumberRuleViolationException ex = assertThrows(NumberRuleViolationException.class,
                () -> withTask.apply(table, event));

        assertEquals("task-42", ex.getTaskId());
        assertTrue(ex.getMessage().contains("task=task-42"));
    }

    @Test
    void shouldRefreshRuleWhenPureDataTypeChanged() {
        TapTable table = new TapTable("orders");
        TapField field = new TapField("amount", "NUMBER(19,0)")
                .pureDataType("decimal").precision(19).scale(0);
        table.add(field);

        TapInsertRecordEvent first = TapInsertRecordEvent.create().table("orders")
                .after(single("amount", new BigDecimal("42")));
        assertEquals("42", ((TapInsertRecordEvent) service.apply(table, first)).getAfter().get("amount"));

        // 模拟 DDL 后模型刷新：源类型从 decimal 变为 bigint，规则必须立即失效
        field.pureDataType("bigint").dataType("LONG");
        TapInsertRecordEvent second = TapInsertRecordEvent.create().table("orders")
                .after(single("amount", new BigDecimal("42")));

        assertSame(second, service.apply(table, second), "模型变化后不应继续按旧的定点规则转换");
    }


    @Test
    void shouldFormatRealWithSevenSignificantDigits() {
        TapTable table = new TapTable("o");
        table.add(new TapField("v", "FLOAT").pureDataType("real"));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("v", 1.100000023841858D);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("o").after(after);

        AttunityRawNumber result = (AttunityRawNumber) ((TapInsertRecordEvent) service.apply(table, event))
                .getAfter().get("v");

        assertEquals("1.1", result.getText(), "REAL4 取 7 位有效数字");
    }

    @Test
    void shouldFormatDoubleWithFourteenSignificantDigits() {
        TapTable table = new TapTable("o");
        table.add(new TapField("v", "DOUBLE").pureDataType("float"));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("v", 2.718281828459045D);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("o").after(after);

        AttunityRawNumber result = (AttunityRawNumber) ((TapInsertRecordEvent) service.apply(table, event))
                .getAfter().get("v");

        assertEquals("2.718281828459", result.getText(), "REAL8 取 14 位有效数字并去掉无意义尾零");
    }

    @Test
    void shouldFormatFloatExponentAndZero() {
        TapTable table = new TapTable("o");
        table.add(new TapField("v", "DOUBLE").pureDataType("double"));

        assertEquals("1E-7", floatText(table, 1.0E-7D));
        assertEquals("4.9E-324", floatText(table, Double.MIN_VALUE), "极小值保留可表达的指数形式");
        assertEquals("0", floatText(table, 0.0D));
        assertEquals("-2.5", floatText(table, -2.5D));
    }

    @Test
    void shouldWriteNonFiniteFloatAsNull() {
        TapTable table = new TapTable("o");
        table.add(new TapField("v", "DOUBLE").pureDataType("double"));
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("v", Double.NaN);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("o").after(after);

        assertNull(((TapInsertRecordEvent) service.apply(table, event)).getAfter().get("v"));
    }

    private String floatText(TapTable table, double value) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("v", value);
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("o").after(after);
        return ((AttunityRawNumber) ((TapInsertRecordEvent) service.apply(table, event))
                .getAfter().get("v")).getText();
    }

    @Test
    void shouldExposeRuleDescriptionPerTable() {
        TapTable table = orders();
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders").after(row());
        service.apply(table, event);

        String description = service.describe("orders");

        assertTrue(description.contains("task=test"));
        assertTrue(description.contains("\"table\":\"orders\""));
        assertTrue(description.contains("quantity"));
        assertEquals("", service.describe("unknown"));
    }

    @Test
    void shouldRebuildPlanWhenModelChanged() {
        TapTable table = orders();
        TapInsertRecordEvent event = TapInsertRecordEvent.create().table("orders")
                .after(single("quantity", new BigDecimal("42")));
        service.apply(table, event);

        table.getNameFieldMap().get("quantity").scale(2);
        TapInsertRecordEvent another = TapInsertRecordEvent.create().table("orders")
                .after(single("quantity", new BigDecimal("42")));
        String value = (String) ((TapInsertRecordEvent) service.apply(table, another)).getAfter().get("quantity");

        assertEquals("42.00", value, "模型变化后规则应重建");
    }
}
