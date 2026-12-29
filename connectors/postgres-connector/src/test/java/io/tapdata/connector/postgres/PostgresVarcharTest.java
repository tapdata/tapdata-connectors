package io.tapdata.connector.postgres;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.entity.mapping.type.TapStringMapping;
import io.tapdata.entity.schema.type.TapType;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PostgresVarcharTest {
    @Test
    void expandsOnlyForByteBasedTargets() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        TapStringMapping source = new TapStringMapping();
        source.from(mapper.convertValue(mapper.readTree(getClass().getResource("/spec_postgres.json"))
                .path("dataTypes").path("character varying[($byte)]"), Map.class));
        TapType type = source.toTapType("character varying(100)", Map.of("byte", "100"));
        TapStringMapping target = new TapStringMapping();
        target.setBytes(65533L);
        assertEquals("varchar(300)", target.fromTapType("varchar[($byte)]", type).getData());
        TapType oversized = source.toTapType("character varying(21845)", Map.of("byte", "21845"));
        assertEquals("varchar(65533)", target.fromTapType("varchar[($byte)]", oversized).getData());
        target.setByteRatio(3);
        assertEquals("varchar(100)", target.fromTapType("varchar[($byte)]", type).getData());
    }
}
