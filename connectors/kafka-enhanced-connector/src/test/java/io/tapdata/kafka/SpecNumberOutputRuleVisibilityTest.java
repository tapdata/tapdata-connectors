package io.tapdata.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SpecNumberOutputRuleVisibilityTest {

    @Test
    void shouldDependOnRelativeSchemaModeAndSupportCustom() throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/spec_kafka_enhanced.json")) {
            JSONObject spec = JSON.parseObject(new String(in.readAllBytes(), StandardCharsets.UTF_8));
            JSONObject props = spec.getJSONObject("configOptions")
                    .getJSONObject("node").getJSONObject("properties");
            JSONObject reactions = props.getJSONObject("numberOutputRule").getJSONObject("x-reactions");

            JSONArray dependencies = reactions.getJSONArray("dependencies");
            assertEquals(".schemaMode", dependencies.getString(0),
                    "必须使用相对路径，否则任务表单解析不到结构模式");
            assertEquals("{{$deps[0]==='STANDARD_JSON' || $deps[0]==='CUSTOM'}}",
                    reactions.getJSONObject("fulfill").getJSONObject("state").getString("visible"));
        }
    }
}
