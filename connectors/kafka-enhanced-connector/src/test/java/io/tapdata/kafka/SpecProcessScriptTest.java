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
        JSONObject script = props.getJSONObject("processScript");
        assertEquals("${processScriptTitle}", script.getString("title"));
        assertEquals("${processScriptTip}", script.getJSONObject("x-decorator-props").getString("tooltip"));
        assertEquals("FormCollapse", help.getString("x-component"));
        String activeKey = help.getJSONObject("x-component-props").getString("activeKey");
        JSONObject panels = help.getJSONObject("properties");
        assertFalse(activeKey.isBlank() || panels.containsKey(activeKey), "Help should start collapsed");
        JSONObject panel = panels.getJSONObject("guide");
        assertEquals("FormCollapse.Item", panel.getString("x-component"));
        assertEquals("${processScriptHelp}", panel.getJSONObject("x-component-props").getString("title"));
        JSONObject sections = panel.getJSONObject("properties");
        for (String key : List.of("processScriptOutput", "processScriptExamples", "processScriptInput")) {
            JSONObject section = sections.getJSONObject(key);
            assertEquals("void", section.getString("type"));
            assertEquals("Text", section.getString("x-component"));
            assertEquals("${" + key + "}", section.getJSONObject("x-component-props").getString("content"));
        }
        assertEquals(69, help.getIntValue("x-index"));
        assertTrue(help.getIntValue("x-index") < props.getJSONObject("processScript").getIntValue("x-index"));
        JSONObject reactions = help.getJSONObject("x-reactions");
        assertEquals(List.of("__TAPDATA.connection_type", "$inputs", ".schemaMode"), reactions.getJSONArray("dependencies"));
        assertEquals("{{$deps[0]!=='source' && $deps[1].length && $deps[2]==='CUSTOM'}}",
                reactions.getJSONObject("fulfill").getJSONObject("state").getString("visible"));
        for (String language : List.of("zh_CN", "zh_TW", "en_US")) {
            JSONObject messages = spec.getJSONObject("messages").getJSONObject(language);
            assertTrue(messages.getString("processScriptTip").contains("value"));
            assertFalse(messages.getString("processScriptTitle").isBlank());
            assertTrue(messages.getString("processScriptHelp").length() < 48);
            String examples = messages.getString("processScriptExamples");
            assertEquals(3, examples.lines().count());
            assertTrue(examples.lines().findFirst().orElseThrow().contains("return { value: record.data };"));
            assertTrue(examples.contains("return record;"));
            assertTrue(examples.contains("return { value: null };"));
            for (String term : List.of("process(record, op, conditionKeys)", "before", "after", "DDL", "ddl", "event")) {
                assertTrue(messages.getString("processScriptInput").contains(term), language + " " + term);
            }
            for (String term : List.of("value", "key", "header", "partition")) {
                assertTrue(messages.getString("processScriptOutput").contains(term), language + " " + term);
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
