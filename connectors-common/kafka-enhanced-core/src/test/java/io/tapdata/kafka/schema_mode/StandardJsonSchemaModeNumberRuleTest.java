package io.tapdata.kafka.schema_mode;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.kafka.IKafkaService;
import io.tapdata.kafka.KafkaConfig;
import io.tapdata.kafka.schema_mode.numberrule.NumberRuleService;
import io.tapdata.kafka.schema_mode.numberrule.TestLog;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证接入点行为：数值规则只作用于消息体，Key 仍由原始值计算（AC06）。
 */
class StandardJsonSchemaModeNumberRuleTest {

    private static KafkaConfig config(String rule) {
        return new KafkaConfig(null, "test") {
            @Override
            @SuppressWarnings("unchecked")
            public <T> T nodeConfigGet(String key, T def) {
                if (NumberRuleService.CONFIG_KEY.equals(key)) {
                    return (T) rule;
                }
                return def;
            }

            @Override
            public int getNodePartitionSize() {
                return 0;
            }
        };
    }

    private static IKafkaService service(String rule, Log log) {
        KafkaConfig config = config(rule);
        return (IKafkaService) Proxy.newProxyInstance(
                StandardJsonSchemaModeNumberRuleTest.class.getClassLoader(),
                new Class[]{IKafkaService.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getConfig":
                            return config;
                        case "getLog":
                            return log;
                        default:
                            return defaultValue(method.getReturnType());
                    }
                });
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == double.class) {
            return 0D;
        }
        if (type == float.class) {
            return 0F;
        }
        return 0;
    }

    private static StandardJsonSchemaMode mode(IKafkaService kafkaService) {
        return new StandardJsonSchemaMode(kafkaService) {
            @Override
            protected String topic(TapTable table, TapEvent tapEvent) {
                return "orders";
            }
        };
    }

    private static TapTable table() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("order_no", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0).primaryKeyPos(1));
        table.add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4));
        return table;
    }

    private static TapInsertRecordEvent event() {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("order_no", new BigDecimal("42"));
        after.put("amount", new BigDecimal("123.45"));
        return TapInsertRecordEvent.create().table("orders").after(after);
    }

    @Test
    void shouldConvertBodyAndKeepKeyFromOriginalValue() {
        StandardJsonSchemaMode mode = mode(service("ATTUNITY", new TestLog()));

        List<ProducerRecord<Object, Object>> records = mode.fromTapEvent(table(), event());

        assertEquals(1, records.size());
        ProducerRecord<Object, Object> record = records.get(0);
        String value = String.valueOf(record.value());
        assertTrue(value.contains("\"order_no\":\"42\""), "消息体定点列应为字符串：" + value);
        assertTrue(value.contains("\"amount\":\"123.4500\""), "金额应为定点字符串：" + value);
        String key = String.valueOf(record.key());
        assertTrue(key.contains("\"order_no\":42"), "Key 必须由原始值计算（数字不带引号）：" + key);
        assertFalse(key.contains("\"order_no\":\"42\""), "Key 不得被规则改写：" + key);
    }

    @Test
    void shouldKeepBodyUnchangedWhenRuleDisabled() {
        StandardJsonSchemaMode mode = mode(service("DEFAULT", new TestLog()));

        List<ProducerRecord<Object, Object>> records = mode.fromTapEvent(table(), event());

        String value = String.valueOf(records.get(0).value());
        assertTrue(value.contains("\"order_no\":42"), "默认规则下仍为数字：" + value);
        assertTrue(value.contains("\"amount\":123.45"), "默认规则下仍为数字：" + value);
    }
}
