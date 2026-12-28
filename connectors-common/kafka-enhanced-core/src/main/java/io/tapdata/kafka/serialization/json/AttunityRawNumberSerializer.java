package io.tapdata.kafka.serialization.json;

import com.alibaba.fastjson.serializer.JSONSerializer;
import com.alibaba.fastjson.serializer.ObjectSerializer;
import io.tapdata.kafka.schema_mode.numberrule.AttunityRawNumber;

import java.io.IOException;
import java.lang.reflect.Type;

/**
 * 把 {@link AttunityRawNumber} 以原始数字文本写出（不加引号）。
 */
public class AttunityRawNumberSerializer implements ObjectSerializer {

    @Override
    public void write(JSONSerializer serializer, Object object, Object fieldName, Type fieldType, int features)
            throws IOException {
        serializer.getWriter().append(((AttunityRawNumber) object).getText());
    }
}
