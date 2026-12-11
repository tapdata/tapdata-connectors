package io.tapdata.kafka.schema_mode;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.kafka.schema_mode.numberrule.AttunityRawNumber;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * CUSTOM 模式在 processScript 前应用数值规则：body 用转换后的值，Key 用原始值。
 */
class CustomSchemaModeDataTest {

    private static TapEvent event(int type, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("v", value);
        switch (type) {
            case 0:
                return TapInsertRecordEvent.create().table("t").after(row);
            case 1:
                return TapUpdateRecordEvent.create().table("t").after(row).before(row);
            default:
                return TapDeleteRecordEvent.create().table("t").before(row);
        }
    }

    @Test
    void shouldUseConvertedValueForBody() {
        Map<String, Object> allData = CustomSchemaMode.buildAllData(
                event(0, new BigDecimal("42")), event(0, "42"));

        assertEquals("42", ((Map<?, ?>) allData.get("after")).get("v"));
        assertTrue(((Map<?, ?>) allData.get("before")).isEmpty());
    }

    @Test
    void shouldKeepOriginalValueForKey() {
        TapEvent original = event(0, new BigDecimal("42"));
        TapEvent converted = event(0, "42");

        assertEquals(new BigDecimal("42"), CustomSchemaMode.keyData(original).get("v"),
                "Key 必须使用原始数值");
        assertEquals("42", CustomSchemaMode.keyData(converted).get("v"));
    }

    @Test
    void shouldCarryConvertedBeforeAndAfterForUpdate() {
        TapEvent original = event(1, new BigDecimal("43"));
        TapEvent converted = event(1, "43");

        Map<String, Object> allData = CustomSchemaMode.buildAllData(original, converted);

        assertEquals("43", ((Map<?, ?>) allData.get("after")).get("v"));
        assertEquals("43", ((Map<?, ?>) allData.get("before")).get("v"));
    }

    @Test
    void shouldNormalizeRawNumberBeforeCustomSerialization() {
        Map<String, Object> allData = CustomSchemaMode.buildAllData(
                event(0, new BigDecimal("1.1")), event(0, new AttunityRawNumber("1.1")));

        Object value = ((Map<?, ?>) allData.get("after")).get("v");
        assertInstanceOf(BigDecimal.class, value);
        String json = TapSimplify.toJson(allData);
        assertTrue(json.contains("\"v\":1.1"), json);
        assertFalse(json.contains("\"text\""), json);
    }

    @Test
    void shouldUseConvertedBeforeForDelete() {
        Map<String, Object> allData = CustomSchemaMode.buildAllData(
                event(2, new BigDecimal("42")), event(2, "42"));

        assertEquals("42", ((Map<?, ?>) allData.get("before")).get("v"));
        assertTrue(((Map<?, ?>) allData.get("after")).isEmpty());
    }
}
