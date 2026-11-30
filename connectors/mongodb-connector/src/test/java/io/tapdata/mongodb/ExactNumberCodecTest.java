package io.tapdata.mongodb;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.mongodb.codecs.TapdataBigDecimalCodec;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.bson.*;
import org.bson.codecs.EncoderContext;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ExactNumberCodecTest {
    private TapCodecsRegistry registry() {
        TapCodecsRegistry registry = new TapCodecsRegistry();
        new MongodbConnector().registerCapabilities(new ConnectorFunctions(), registry);
        return registry;
    }

    @Test
    void finiteDecimalsUsePortableExactPayloadAndExistingBsonWriter() {
        TapCodecsRegistry source = registry();
        // Independent registries reproduce validator / other-target default decoding.
        for (String text : Arrays.asList("9007199254740993.00100",
                "12345678901234567890.12345678901234", "1E+309", "1E-6176", "-1E+309", "0.00000")) {
            BigDecimal expected = new BigDecimal(text);
            TapNumberValue wrapped = (TapNumberValue) source.getCustomToTapValueCodec(Decimal128.class)
                    .toTapValue(new Decimal128(expected), new TapNumber());
            assertEquals(TapNumberValue.class, wrapped.getClass());
            assertEquals(expected, wrapped.numberValue());
            for (TapCodecsRegistry target : Arrays.asList(new TapCodecsRegistry(), registry())) {
                Object decoded = target.getValueFromDefaultTapValueCodec(wrapped);
                assertEquals(expected, decoded);
                BsonDocument bson = new BsonDocument();
                BsonDocumentWriter writer = new BsonDocumentWriter(bson);
                writer.writeStartDocument();
                writer.writeName("v");
                new TapdataBigDecimalCodec().encode(writer, (BigDecimal) decoded,
                        EncoderContext.builder().build());
                writer.writeEndDocument();
                assertEquals(expected, bson.getDecimal128("v").getValue().bigDecimalValue());
            }
        }
    }

    @Test
    void nestedFilterValuesDecodeWithAnIndependentRegistry() {
        Map<String, Object> nested = new LinkedHashMap<>();
        BigDecimal expected = new BigDecimal("9007199254740993.00100");
        nested.put("v", new Decimal128(expected));
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("nested", nested);
        row.put("array", new ArrayList<>(Arrays.asList(new Decimal128(expected))));
        TapCodecsFilterManager.create(registry()).transformToTapValueMap(row, new LinkedHashMap<String, TapField>());
        TapCodecsFilterManager.create(new TapCodecsRegistry()).transformFromTapValueMap(row);
        assertEquals(expected, ((Map<?, ?>) row.get("nested")).get("v"));
        assertEquals(expected, ((List<?>) row.get("array")).get(0));
    }

    @Test
    void specialDecimalValuesKeepLegacyDoubleBehavior() {
        TapCodecsRegistry registry = registry();
        for (Decimal128 input : Arrays.asList(Decimal128.NaN, Decimal128.POSITIVE_INFINITY,
                Decimal128.NEGATIVE_INFINITY, Decimal128.NEGATIVE_ZERO)) {
            TapNumberValue value = (TapNumberValue) registry.getCustomToTapValueCodec(Decimal128.class)
                    .toTapValue(input, new TapNumber());
            assertEquals(input.doubleValue(), value.numberValue());
        }
    }
}
