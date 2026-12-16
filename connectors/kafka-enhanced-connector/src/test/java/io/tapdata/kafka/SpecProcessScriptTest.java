package io.tapdata.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SpecProcessScriptTest {
    @Test
    void showsLocalizedHelpOnlyForCustomTargets() throws Exception {
        JSONObject spec = readSpec();
        JSONObject props = spec.getJSONObject("configOptions").getJSONObject("node").getJSONObject("properties");
        assertFalse(props.containsKey("processScriptHelp"), "Keep help on the editor label");
        JSONObject script = props.getJSONObject("processScript");
        assertEquals("JsEditor", script.getString("x-component"));
        assertEquals("${processScriptTitle}", script.getString("title"));
        assertEquals("${processScriptTip}", script.getJSONObject("x-decorator-props").getString("tooltip"));
        JSONObject reactions = script.getJSONObject("x-reactions");
        assertEquals(List.of("__TAPDATA.connection_type", "$inputs", ".schemaMode"), reactions.getJSONArray("dependencies"));
        assertEquals("{{$deps[0]!=='source' && $deps[1].length && $deps[2]==='CUSTOM'}}",
                reactions.getJSONObject("fulfill").getJSONObject("state").getString("visible"));
        for (String language : List.of("zh_CN", "zh_TW", "en_US")) {
            JSONObject messages = spec.getJSONObject("messages").getJSONObject(language);
            assertFalse(messages.getString("processScriptTitle").isBlank());
            String tip = messages.getString("processScriptTip");
            assertTrue(tip.lines().count() >= 6, language);
            for (String term : List.of("record.tableName", "op", "conditionKeys", "before", "after", "DDL",
                    "ddl", "event", "key", "header", "partition", "return { value: record.data };",
                    "return record;", "return { value: null };")) {
                assertTrue(tip.contains(term), language + " " + term);
            }
        }
    }

    @Test
    void editorRoundTripsOneDefaultFunction() throws Exception {
        JSONObject script = readSpec().getJSONObject("configOptions").getJSONObject("node")
                .getJSONObject("properties").getJSONObject("processScript");
        JSONObject editor = script.getJSONObject("x-component-props");
        String source = script.getString("default");
        // JavaScript [^] matches every character, including line breaks.
        String body = source.replaceFirst(editor.getString("beforeRegexp").replace("[^]", "(?s:.)"), "")
                .replaceFirst(editor.getString("afterRegexp"), "");
        assertEquals(source, editor.getString("before") + body + editor.getString("after"));
        assertFalse(body.contains("function process"));
        assertTrue(body.contains("value: record.data"));
        assertTrue(body.contains("header: record.header"));
        assertTrue(body.contains("record.key != null"));
        assertFalse(body.contains("partition"));
    }

    private static JSONObject readSpec() throws Exception {
        try (InputStream in = SpecProcessScriptTest.class.getResourceAsStream("/spec_kafka_enhanced.json")) {
            assertNotNull(in);
            return JSON.parseObject(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }
}
