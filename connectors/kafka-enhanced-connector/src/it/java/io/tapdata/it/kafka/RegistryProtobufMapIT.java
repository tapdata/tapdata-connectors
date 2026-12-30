package io.tapdata.it.kafka;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.kafka.IKafkaService;
import io.tapdata.kafka.KafkaConfig;
import io.tapdata.kafka.schema_mode.RegistryProtobufMode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label.LABEL_REPEATED;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type.TYPE_UINT64;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RegistryProtobufMapIT {
    private static Map<String, Object> read(Descriptor descriptor, byte[] bytes) throws Exception {
        IKafkaService service = mock(IKafkaService.class);
        when(service.getConfig()).thenReturn(mock(KafkaConfig.class));
        RegistryProtobufMode mode = new RegistryProtobufMode(service);
        DynamicMessage message = DynamicMessage.parseFrom(descriptor, bytes);
        ConsumerRecord<String, DynamicMessage> record = new ConsumerRecord<>("events", 0, 0L, "id", message);
        return ((TapInsertRecordEvent) mode.toTapEvent(record)).getAfter();
    }

    private static Descriptor event(FieldDescriptorProto.Type keyType) throws Exception {
        DescriptorProto.Builder entry = DescriptorProto.newBuilder().setName("AttributesEntry")
                .addField(FieldDescriptorProto.newBuilder().setName("key").setNumber(1).setType(keyType))
                .addField(FieldDescriptorProto.newBuilder().setName("value").setNumber(2).setType(TYPE_STRING));
        DescriptorProto.Builder event = DescriptorProto.newBuilder().setName("Event")
                .addNestedType(entry.clone().setOptions(MessageOptions.newBuilder().setMapEntry(true)))
                .addNestedType(entry.setName("Pair"))
                .addField(FieldDescriptorProto.newBuilder().setName("attributes").setNumber(1)
                        .setLabel(LABEL_REPEATED).setType(TYPE_MESSAGE).setTypeName("AttributesEntry"))
                .addField(FieldDescriptorProto.newBuilder().setName("pairs").setNumber(2)
                        .setLabel(LABEL_REPEATED).setType(TYPE_MESSAGE).setTypeName("Pair"))
                .addField(FieldDescriptorProto.newBuilder().setName("unset").setNumber(3).setType(TYPE_STRING));
        return FileDescriptor.buildFrom(FileDescriptorProto.newBuilder().setName("event.proto")
                .setSyntax("proto3").addMessageType(event).build(), new FileDescriptor[0]).findMessageTypeByName("Event");
    }

    private static DynamicMessage pair(Descriptor type, Object key, String value) {
        return DynamicMessage.newBuilder(type).setField(type.findFieldByNumber(1), key)
                .setField(type.findFieldByNumber(2), value).build();
    }

    @Test
    void onlyDeclaredMapsBecomeDocuments() throws Exception {
        Descriptor event = event(TYPE_STRING);
        var attributes = event.findFieldByName("attributes");
        var pairs = event.findFieldByName("pairs");
        DynamicMessage message = DynamicMessage.newBuilder(event)
                .addRepeatedField(attributes, pair(attributes.getMessageType(), "red", "r1"))
                .addRepeatedField(attributes, pair(attributes.getMessageType(), "blue", ""))
                .addRepeatedField(pairs, pair(pairs.getMessageType(), "red", "r1"))
                .build();
        Map<String, Object> data = read(event, message.toByteArray());
        assertEquals(Map.of("red", "r1", "blue", ""), data.get("attributes"));
        assertEquals(List.of(Map.of("key", "red", "value", "r1")), data.get("pairs"));
        assertFalse(data.containsKey("unset"));
        assertFalse(read(event, new byte[0]).containsKey("attributes"));
    }

    @Test
    void keepsUnsignedKeysAndUsesLastValueForDuplicateKeys() throws Exception {
        Descriptor event = event(TYPE_UINT64);
        var attributes = event.findFieldByName("attributes");
        DynamicMessage message = DynamicMessage.newBuilder(event)
                .addRepeatedField(attributes, pair(attributes.getMessageType(), -1L, "first"))
                .addRepeatedField(attributes, pair(attributes.getMessageType(), -1L, "last"))
                .build();
        assertEquals(Map.of("18446744073709551615", "last"), read(event, message.toByteArray()).get("attributes"));
    }

    @Test
    void convertsMapsNestedInsideMessageValues() throws Exception {
        Struct inner = Struct.newBuilder().putFields("red", Value.newBuilder().setStringValue("r1").build()).build();
        Struct outer = Struct.newBuilder().putFields("profile", Value.newBuilder().setStructValue(inner).build()).build();
        assertEquals(Map.of("profile", Map.of("struct_value", Map.of("fields",
                Map.of("red", Map.of("string_value", "r1"))))), read(Struct.getDescriptor(), outer.toByteArray()).get("fields"));
    }
}
