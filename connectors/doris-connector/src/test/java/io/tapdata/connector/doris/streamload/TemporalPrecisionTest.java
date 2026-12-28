package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.connector.doris.DorisConnector;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.conversion.impl.TableFieldTypesGeneratorImpl;
import io.tapdata.entity.conversion.impl.TargetTypesGeneratorImpl;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TemporalPrecisionTest {
    @Test
    void dmPrecisionSurvivesTargetInference() throws Exception {
        for (int scale : new int[]{6, 3, 0}) {
            String target = infer(scale);
            assertEquals("datetime(" + scale + ")", target.toLowerCase(java.util.Locale.ROOT));
        }
    }

    static String infer(int scale) throws Exception {
        TapField source = new TapField("v", "TIMESTAMP(" + scale + ")");
        new TableFieldTypesGeneratorImpl().autoFill(source, types("dm-timestamp.json"));
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        fields.put("v", source);
        return new TargetTypesGeneratorImpl().convert(fields, types("spec_doris.json"), codecs())
                .getData().get("v").getDataType();
    }

    @Test
    void jsonPrecision() throws Throwable {
        checkPrecision(new JsonSerializer());
    }

    @Test
    void csvPrecision() throws Throwable {
        checkPrecision(new CsvSerializer());
    }

    private void checkPrecision(MessageSerializer serializer) throws Throwable {
        TapTable table = new TapTable("t").add(new TapField("v", "datetime(6)").tapType(new TapDateTime()));
        for (String suffix : new String[]{".797123", ".999999", ".001", ""}) {
            String value = "2026-12-11T15:37:59" + suffix;
            TapInsertRecordEvent event = new TapInsertRecordEvent().init().after(java.util.Collections.singletonMap("v", value + "Z"));
            String actual = new String(serializer.serialize(table, event, false), StandardCharsets.UTF_8);
            assertTrue(actual.contains(value.replace('T', ' ')), actual);
        }
    }

    private static TapCodecsFilterManager codecs() {
        TapCodecsRegistry registry = new TapCodecsRegistry();
        new DorisConnector().registerCapabilities(new ConnectorFunctions(), registry);
        return TapCodecsFilterManager.create(registry);
    }

    private static DefaultExpressionMatchingMap types(String resource) throws Exception {
        try (InputStream input = TemporalPrecisionTest.class.getClassLoader().getResourceAsStream(resource)) {
            assertNotNull(input);
            ObjectMapper mapper = new ObjectMapper();
            return DefaultExpressionMatchingMap.map(mapper.convertValue(mapper.readTree(input).get("dataTypes"),
                    new TypeReference<LinkedHashMap<String, DataMap>>() {}));
        }
    }
}
