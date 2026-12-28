package io.tapdata.oceanbase.cdc;

import io.tapdata.data.ob.Value;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OceanbaseDatetimeTest {
    @Test
    void usesResolvedDatabaseZoneEvenWhenConfiguredOffsetDefaultsToZero() {
        OceanbaseConfig config = new OceanbaseConfig();
        config.setZoneOffsetHour(0);
        config.setZoneId(ZoneId.of("Asia/Shanghai"));
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(config, "test");
        ReflectionTestUtils.setField(reader, "dataTypeMap", Map.of("orders.created", "datetime"));
        Value value = Value.newBuilder().setValueString("2026-12-24 10:54:38.123456").build();
        assertEquals(LocalDateTime.parse("2026-12-24T02:54:38.123456"),
                ReflectionTestUtils.invokeMethod(reader, "parseValueString", "orders.created", value));
        config.setZoneId(ZoneId.of("+05:30"));
        assertEquals(LocalDateTime.parse("2026-12-24T05:24:38.123456"),
                ReflectionTestUtils.invokeMethod(reader, "parseValueString", "orders.created", value));
    }
}
