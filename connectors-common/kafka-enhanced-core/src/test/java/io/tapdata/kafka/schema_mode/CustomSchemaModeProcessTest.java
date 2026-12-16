package io.tapdata.kafka.schema_mode;

import com.alibaba.fastjson.JSON;
import io.tapdata.connector.error.KafkaErrorCodes;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapExCode;
import io.tapdata.kafka.IKafkaService;
import io.tapdata.kafka.KafkaConfig;
import io.tapdata.kafka.KafkaEnhancedCoreConnector;
import io.tapdata.kafka.schema_mode.numberrule.NumberRuleService;
import io.tapdata.kafka.schema_mode.numberrule.TestLog;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.core.utils.CommonUtils;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CustomSchemaModeProcessTest {
    private static CustomSchemaMode mode(String body) {
        KafkaConfig config = new KafkaConfig(null, "test") {
            @Override
            public String getNodeScript() {
                return "function process(record, op, conditionKeys){" + body + "}";
            }

            @Override
            @SuppressWarnings("unchecked")
            public <T> T nodeConfigGet(String key, T def) {
                return NumberRuleService.CONFIG_KEY.equals(key) ? (T) "DEFAULT" : def;
            }
        };
        IKafkaService service = (IKafkaService) Proxy.newProxyInstance(
                IKafkaService.class.getClassLoader(), new Class<?>[]{IKafkaService.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getConfig": return config;
                        case "getLog": return new TestLog();
                        default: throw new UnsupportedOperationException(method.getName());
                    }
                });
        return new CustomSchemaMode(service) {
            @Override
            protected String initBuildInMethod() {
                // The standalone connector has no engine utility classes. These scripts only use their arguments.
                return "";
            }

            @Override
            protected String topic(TapTable table, TapEvent event) {
                return table.getId();
            }
        };
    }

    private static ProducerRecord<Object, Object> write(boolean ddl, String script) throws Exception {
        return write(ddl, script, 123L);
    }

    private static ProducerRecord<Object, Object> write(boolean ddl, String script, long timestamp) throws Exception {
        CustomSchemaMode mode = mode(script);
        try {
            if (ddl) {
                TapNewFieldEvent event = new TapNewFieldEvent();
                event.setTime(timestamp);
                event.setTableId("topic");
                event.setOriginDDL("ALTER TABLE t ADD v INT");
                return mode.fromTapDDLEvent(event);
            }
            TapTable table = new TapTable("topic").add(new TapField("id", "LONG").primaryKeyPos(1));
            TapInsertRecordEvent event = TapInsertRecordEvent.create().table("topic").after(Map.of("id", 42L));
            event.setTime(timestamp);
            return mode.fromTapEvent(table, event).get(0);
        } finally {
            mode.close();
        }
    }

    private static RetryOptions retryOptions(boolean ddl, Throwable failure) throws Throwable {
        ConnectorFunctions functions = new ConnectorFunctions();
        new KafkaEnhancedCoreConnector().registerCapabilities(functions, new TapCodecsRegistry());
        PDKMethod method = ddl ? PDKMethod.TARGET_ALTER_TABLE : PDKMethod.TARGET_WRITE_RECORD;
        return functions.getErrorHandleFunction().needRetry(null, method, failure);
    }

    @Test
    void preservesDefaultRetryForUnrelatedFailures() throws Throwable {
        TapCodeException scriptFailure = assertThrows(TapCodeException.class, () -> write(false, "return record;"));
        for (Throwable failure : new Throwable[]{
                new TimeoutException("broker timeout"),
                new TapCodeException(KafkaErrorCodes.TIME_OUT, "broker timeout"),
                new NumberFormatException("unrelated"),
                new RuntimeException(scriptFailure.getMessage())}) {
            RetryOptions options = retryOptions(false, failure);
            assertTrue(options.isNeedRetry());
            assertNotNull(options.getBeforeRetryMethod());
        }
    }

    @Test
    void scriptResultErrorCodeIsNotRecoverable() throws NoSuchFieldException {
        TapExCode code = KafkaErrorCodes.class.getField("INVALID_PROCESS_SCRIPT_RESULT").getAnnotation(TapExCode.class);
        assertFalse(code.recoverable());
        assertTrue(code.describeCN().contains("消息生成脚本"));
        assertTrue(code.solutionCN().contains("消息正文"));
        assertTrue(code.describe().contains("Message script"));
    }

    private static void checkFailure(boolean ddl, String body, String... parts) throws Throwable {
        TapCodeException failure = assertThrows(TapCodeException.class, () -> write(ddl, body));
        // PDKInvocationMonitor rejects connector-defined subclasses loaded by the plugin class loader.
        assertSame(TapCodeException.class, failure.getClass());
        assertEquals(KafkaErrorCodes.INVALID_PROCESS_SCRIPT_RESULT, failure.getCode());
        assertArrayEquals(new String[]{failure.getMessage()}, failure.getDynamicDescriptionParameters());
        for (String part : parts) {
            assertTrue(failure.getMessage().contains(part), failure::getMessage);
        }
        assertTrue(failure.getMessage().contains("Kafka message script"));
        assertFalse(failure.getMessage().contains("$."));
        assertFalse(failure.getMessage().contains("processScript"));
        assertFalse(failure.getMessage().contains("private-input"));
        assertFalse(failure.getMessage().contains("2147483648"));
        assertNull(failure.getCause());
        for (Throwable error : new Throwable[]{failure, new RuntimeException(new IllegalStateException(failure))}) {
            // The target wraps unclassified failures in a recoverable write error before invoking the runner.
            Throwable matched = CommonUtils.matchThrowable(error, TapCodeException.class);
            assertSame(failure, matched);
            RetryOptions options = retryOptions(ddl, error);
            assertFalse(options.isNeedRetry(), failure::getMessage);
            assertNull(options.getBeforeRetryMethod());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void distinguishesMissingAndNullValue(boolean ddl) throws Throwable {
        for (String body : new String[]{"return record;", "return {};"}) {
            checkFailure(ddl, body, "did not include the message body (value)", "return { value: record.data };");
        }
        checkFailure(ddl, "return {value:null};", "returned null for the message body (value)", "return { value: record.data };");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reportsOnlyExistingFormatFailures(boolean ddl) throws Throwable {
        checkFailure(ddl, "return {value:1, header:'private-input'};",
                "a string", "message headers (header)", "key-value object", "header: { op: op }", "omit header");
        checkFailure(ddl, "return {value:1, header:null};",
                "null", "message headers (header)", "header: { op: op }", "omit header");
        for (String partition : new String[]{"private-input", "2147483648"}) {
            checkFailure(ddl, "return {value:1, partition:'" + partition + "'};",
                    "a string", "partition number", "integer", "partition: 0", "omit partition");
        }
        RuntimeException scriptError = assertThrows(RuntimeException.class,
                () -> write(ddl, "throw new Error('script-failed');"));
        assertTrue(scriptError.getMessage().contains("script-failed"));
        assertFalse(scriptError.getMessage().contains("Kafka message script"));
        assertTrue(retryOptions(ddl, scriptError).isNeedRetry());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsNonObjectResultsWithoutRetry(boolean ddl) throws Throwable {
        checkFailure(ddl, "return 'private-input';", "a string", "object", "return { value: record.data };");
        checkFailure(ddl, "return 42;", "a number", "object", "return { value: record.data };");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsNegativePartitionsWithoutRetry(boolean ddl) throws Throwable {
        for (String partition : new String[]{"-1", "'-1'"}) {
            checkFailure(ddl, "return {value:1, partition:" + partition + "};",
                    "partition", "zero or greater", "partition: 0", "omit partition");
        }
        assertEquals(0, write(ddl, "return {value:1, partition:0};").partition());
        IllegalArgumentException otherFailure = assertThrows(IllegalArgumentException.class,
                () -> write(ddl, "return {value:1, partition:0};", -1L));
        assertTrue(retryOptions(ddl, otherFailure).isNeedRetry());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesExplicitMessageAndNullReturn(boolean ddl) throws Exception {
        for (String partition : new String[]{"2", "'2'"}) {
            ProducerRecord<Object, Object> result = write(ddl,
                    "return {value:'body',key:'key',header:{custom:op},partition:" + partition + "};");
            assertEquals("topic", result.topic());
            assertEquals(123L, result.timestamp());
            assertEquals("body", result.value());
            assertEquals("key", result.key());
            assertEquals(2, result.partition());
            assertArrayEquals((ddl ? "DDL" : "INSERT").getBytes(StandardCharsets.UTF_8),
                    result.headers().lastHeader("custom").value());
            assertNull(result.headers().lastHeader("op"));
        }
        ProducerRecord<Object, Object> empty = write(ddl, "return null;");
        assertNull(empty.value());
        assertNull(empty.key());
        assertNull(empty.partition());
        assertFalse(empty.headers().iterator().hasNext());
        assertEquals(123L, empty.timestamp());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesRecordData(boolean ddl) throws Exception {
        ProducerRecord<Object, Object> result = write(ddl, "return {value:record.data};");
        assertArrayEquals((ddl ? "DDL" : "INSERT").getBytes(StandardCharsets.UTF_8),
                result.headers().lastHeader("op").value());
        if (ddl) {
            assertEquals("ALTER TABLE t ADD v INT", JSON.parseObject(result.value().toString()).getString("ddl"));
            assertNotNull(JSON.parseObject(result.value().toString()).getString("event"));
        } else {
            assertEquals(42L, JSON.parseObject(result.value().toString()).getJSONObject("after").getLongValue("id"));
        }
    }
}
