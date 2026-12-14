package io.tapdata.it.numberrule;

import io.tapdata.entity.logger.Log;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 集成测试用日志：记录 info/warn，供断言规则匹配记录。
 */
final class RecordingLog implements Log {

    private final List<String> lines = Collections.synchronizedList(new ArrayList<>());

    List<String> lines() {
        return new ArrayList<>(lines);
    }

    boolean contains(String fragment) {
        synchronized (lines) {
            return lines.stream().anyMatch(line -> line.contains(fragment));
        }
    }

    @Override
    public void debug(String message, Object... params) {
    }

    @Override
    public void info(String message, Object... params) {
        lines.add(message);
    }

    @Override
    public void trace(String message, Object... params) {
    }

    @Override
    public void warn(String message, Object... params) {
        lines.add(message);
    }

    @Override
    public void error(String message, Object... params) {
        lines.add(message);
    }

    @Override
    public void error(String message, Throwable throwable) {
        lines.add(message);
    }

    @Override
    public void fatal(String message, Object... params) {
    }
}
