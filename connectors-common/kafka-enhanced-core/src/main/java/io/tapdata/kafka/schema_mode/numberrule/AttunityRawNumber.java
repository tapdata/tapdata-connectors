package io.tapdata.kafka.schema_mode.numberrule;

import java.util.Objects;

/**
 * 需要以"原始数字文本"写出的数值（浮点）。
 *
 * <p>fastjson 默认按 Java 最短表示输出浮点；Attunity 兼容模式需要按 REAL4(7)/REAL8(14)
 * 的有效数字输出，因此由本类承载目标文本，序列化器通过
 * {@code writeRaw} 写出（不加引号）。</p>
 */
public final class AttunityRawNumber {

    private final String text;

    public AttunityRawNumber(String text) {
        this.text = text;
    }

    public String getText() {
        return text;
    }

    @Override
    public String toString() {
        return text;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AttunityRawNumber)) {
            return false;
        }
        return Objects.equals(text, ((AttunityRawNumber) o).text);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(text);
    }
}
