package io.tapdata.kafka.schema_mode.numberrule;

import io.tapdata.entity.logger.Log;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 测试用日志实现：记录 info/warn/error，便于断言规则记录。
 */
public class TestLog implements Log {

    public final List<String> messages = Collections.synchronizedList(new ArrayList<>());

    @Override
    public void debug(String message, Object... params) {
    }

    @Override
    public void info(String message, Object... params) {
        messages.add(message);
    }

    @Override
    public void trace(String message, Object... params) {
    }

    @Override
    public void warn(String message, Object... params) {
        messages.add(message);
    }

    @Override
    public void error(String message, Object... params) {
        messages.add(message);
    }

    @Override
    public void error(String message, Throwable throwable) {
        messages.add(message);
    }

    @Override
    public void fatal(String message, Object... params) {
    }
}
