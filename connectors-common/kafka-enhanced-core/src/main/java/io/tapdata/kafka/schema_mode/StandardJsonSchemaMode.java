package io.tapdata.kafka.schema_mode;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.kafka.AbsSchemaMode;
import io.tapdata.kafka.IKafkaService;
import io.tapdata.kafka.constants.KafkaSchemaMode;
import io.tapdata.kafka.schema_mode.numberrule.NumberRuleService;
import io.tapdata.kafka.serialization.StandardDeserializer;
import io.tapdata.kafka.serialization.StandardSerializer;
import io.tapdata.kafka.utils.KafkaUtils;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.exception.NotSupportedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Kafka 标准结构模式服务接口
 *
 * @author <a href="mailto:harsen_lin@163.com">Harsen</a>
 * @version v1.0 2024/9/3 17:00 Create
 */
public class StandardJsonSchemaMode extends AbsSchemaMode {

    private StandardSerializer serializer = new StandardSerializer();
    private StandardDeserializer deserializer = new StandardDeserializer();
    /**
     * 数值类型输出规则（TAP-13399）：默认关闭，仅当节点配置 numberOutputRule=ATTUNITY 时生效。
     * 只作用于"送给序列化器的副本"，Key 与分区仍用原始值计算。
     */
    private final NumberRuleService numberRuleService;

    public StandardJsonSchemaMode(IKafkaService kafkaService) {
        super(KafkaSchemaMode.STANDARD_JSON, kafkaService);
        this.numberRuleService = new NumberRuleService(kafkaService);
    }

    public void sampleOneSchema(String table, TapTable sampleTable) {
        kafkaService.<Long, Object>sampleValue(Collections.singletonList(table), null, record -> {
            if (null != record) {
                if (record.value() instanceof String) {
                    Map<String, Object> data = TapSimplify.fromJson((String) record.value(), Map.class);
                    KafkaUtils.data2TapTableFields(sampleTable, data);
                    return false;
                }
            }
            return true;
        });
    }

    @Override
    public TapEvent toTapEvent(ConsumerRecord<?, ?> consumerRecord) {
        Object value = consumerRecord.value();
        if (value instanceof String) {
            return deserializer.deserialize(consumerRecord.topic(), ((String) value).getBytes());
        } else if (null == value) {
            return null;
        }
        throw new IllegalArgumentException(String.format("record type '%s'", value.getClass().getName()));
    }

    @Override
    public List<ProducerRecord<Object, Object>> fromTapEvent(TapTable table, TapEvent tapEvent) {
        String topic = topic(table, tapEvent);
        Long ts = tapEvent.getTime();

        Map<String, Object> data;
        Headers headers = new RecordHeaders();
        if (tapEvent instanceof TapInsertRecordEvent) {
            TapInsertRecordEvent recordEvent = (TapInsertRecordEvent) tapEvent;
            recordEvent.setTableId(table.getId());
            data = recordEvent.getAfter();
        } else if (tapEvent instanceof TapUpdateRecordEvent) {
            TapUpdateRecordEvent recordEvent = (TapUpdateRecordEvent) tapEvent;
            recordEvent.setTableId(table.getId());
            data = recordEvent.getAfter();
        } else if (tapEvent instanceof TapDeleteRecordEvent) {
            TapDeleteRecordEvent recordEvent = (TapDeleteRecordEvent) tapEvent;
            recordEvent.setTableId(table.getId());
            data = recordEvent.getBefore();
        } else {
            throw new NotSupportedException(String.format("TapEvent type '%s'", tapEvent.getClass().getName()));
        }
        return List.of(new ProducerRecord<>(topic, computePartition(createKafkaKey(data, table), kafkaService.getConfig().getNodePartitionSize()), ts, createKafkaKeyValueMap(data, table), new String(serializer.serialize(topic, numberRuleService.apply(table, tapEvent))), headers));
    }

    public ProducerRecord<Object, Object> fromTapDDLEvent(TapDDLEvent ddlEvent) {
        return new ProducerRecord<>(ddlEvent.getTableId(), null, ddlEvent.getTime(), null, serializer.serialize(ddlEvent.getTableId(), ddlEvent));
    }

    @Override
    public void queryByAdvanceFilter(TapAdvanceFilter filter, TapTable table, Consumer<FilterResults> consumer) {
        List<String> tables = Collections.singletonList(table.getId());
        Integer limit = Optional.ofNullable(filter.getLimit()).orElse(1);
        AtomicInteger total = new AtomicInteger(0);
        FilterResults filterResults = new FilterResults();
        kafkaService.sampleValue(tables, null, consumerRecord -> {
            TapEvent tapEvent = toTapEvent(consumerRecord);
            if (tapEvent instanceof TapInsertRecordEvent) {
                filterResults.add(((TapInsertRecordEvent) tapEvent).getAfter());
            } else if (tapEvent instanceof TapUpdateRecordEvent) {
                filterResults.add(((TapUpdateRecordEvent) tapEvent).getBefore());
            } else if (tapEvent instanceof TapDeleteRecordEvent) {
                filterResults.add(((TapDeleteRecordEvent) tapEvent).getBefore());
            } else {
                return true;
            }
            return total.incrementAndGet() < limit;
        });
        consumer.accept(filterResults);
        throw new NotSupportedException(String.format("Advance filter '%s'", filter));
    }
}
