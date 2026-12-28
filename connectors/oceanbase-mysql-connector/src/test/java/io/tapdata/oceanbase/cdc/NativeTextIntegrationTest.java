package io.tapdata.oceanbase.cdc;

import com.google.protobuf.ByteString;
import io.tapdata.data.ob.ReadLogPayload;
import io.tapdata.data.ob.Value;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeTextIntegrationTest {
    @Test
    @SuppressWarnings("unchecked")
    void preservesNativeValuesAcrossProtobufAndUpdateEvents() throws Exception {
        KVReadOnlyMap<TapTable> tables = mock(KVReadOnlyMap.class);
        when(tables.get("t")).thenReturn(new TapTable("t")
                .add(new TapField("name", "VARCHAR(64)"))
                .add(new TapField("label", "CHAR(16)"))
                .add(new TapField("raw", "VARBINARY(16)")));
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "test") {
            @Override protected void initSource() { }
        };
        reader.init(List.of("t"), tables, 0L, 100, null);
        byte[] binary = {(byte) 0xff, 0};
        ReadLogPayload payload = ReadLogPayload.newBuilder().setTbname("t").setOpValue(4)
                .addBefore(Value.newBuilder().setColumnName("name").setValueBytes(ByteString.copyFromUtf8("中文")))
                .addBefore(Value.newBuilder().setColumnName("label").setValueString(""))
                .addBefore(Value.newBuilder().setColumnName("raw").setValueString("abc"))
                .addAfter(Value.newBuilder().setColumnName("name").setIsNull(true))
                .addAfter(Value.newBuilder().setColumnName("label").setValueBytes(ByteString.copyFromUtf8("A中B😀")))
                .addAfter(Value.newBuilder().setColumnName("raw").setValueBytes(ByteString.copyFrom(binary)))
                .build();
        OceanbaseReaderV2.MessageEvent result = ReflectionTestUtils.invokeMethod(reader, "emit",
                ReadLogPayload.parseFrom(payload.toByteArray()));
        TapUpdateRecordEvent update = (TapUpdateRecordEvent) result.getEvent().get(0);
        Map<String, Object> before = update.getBefore();
        Map<String, Object> after = update.getAfter();
        assertAll(
                () -> assertEquals("中文", before.get("name")),
                () -> assertEquals("", before.get("label")),
                () -> assertArrayEquals(new byte[]{97, 98, 99}, (byte[]) before.get("raw")),
                () -> assertTrue(after.containsKey("name")),
                () -> assertNull(after.get("name")),
                () -> assertEquals("A中B😀", after.get("label")),
                () -> assertArrayEquals(binary, (byte[]) after.get("raw")));
    }
}
