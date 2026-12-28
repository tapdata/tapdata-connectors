package io.tapdata.kafka.schema_mode.numberrule;

/**
 * 数值类型输出规则。
 *
 * <p>作用于 STANDARD_JSON 模式：{@link #ATTUNITY} 时，定点/货币类型（decimal/numeric/money/smallmoney）
 * 输出为字符串，与 Attunity（Qlik Replicate）的 JSON 约定一致；其余类型不受影响。</p>
 *
 * @author gavin
 * @since TAP-13399
 */
public enum NumberOutputRule {
    /**
     * 默认规则：保持现有输出（定点数为 JSON 数字）。
     */
    DEFAULT,
    /**
     * Attunity 兼容：定点/货币输出为定点文本字符串。
     */
    ATTUNITY;

    public static NumberOutputRule from(String value) {
        if (null == value) {
            return DEFAULT;
        }
        return "ATTUNITY".equalsIgnoreCase(value.trim()) ? ATTUNITY : DEFAULT;
    }

    public boolean attunity() {
        return this == ATTUNITY;
    }
}
