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
        JSONObject help = props.getJSONObject("processScriptHelp");
        assertEquals("void", help.getString("type"));
        assertEquals("Text", help.getString("x-component"));
        assertEquals("${processScriptHelp}", help.getJSONObject("x-component-props").getString("content"));
        assertEquals(69, help.getIntValue("x-index"));
        assertTrue(help.getIntValue("x-index") < props.getJSONObject("processScript").getIntValue("x-index"));
        JSONObject reactions = help.getJSONObject("x-reactions");
        assertEquals(List.of("__TAPDATA.connection_type", "$inputs", ".schemaMode"), reactions.getJSONArray("dependencies"));
        assertEquals("{{$deps[0]!=='source' && $deps[1].length && $deps[2]==='CUSTOM'}}",
                reactions.getJSONObject("fulfill").getJSONObject("state").getString("visible"));
        for (String language : List.of("zh_CN", "zh_TW", "en_US")) {
            JSONObject messages = spec.getJSONObject("messages").getJSONObject(language);
            assertTrue(messages.getString("processScriptTip").contains("value"));
            for (String term : List.of("process(record, op, conditionKeys)", "before", "after", "DDL", "partition",
                    "header", "key", "return { value: record.data };", "return record;", "return { value: null };")) {
                assertTrue(messages.getString("processScriptHelp").contains(term), language + " " + term);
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
