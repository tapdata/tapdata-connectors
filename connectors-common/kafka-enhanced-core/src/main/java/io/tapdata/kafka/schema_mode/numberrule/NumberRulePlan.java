package io.tapdata.kafka.schema_mode.numberrule;

import com.alibaba.fastjson.JSON;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 单表数值规则快照。
 *
 * <p>只包含<b>需要处理</b>的数值字段（decimal/numeric/money/smallmoney/real/float）；整数、布尔、
 * 文本、二进制、日期时间等类型不进入规则表，保持原有输出。</p>
 *
 * <p>仅在 Attunity 兼容模式下生效；默认规则不会创建规则表，因此不会影响 Kafka 原生逻辑。</p>
 *
 * <p>规则按"表 id + 模型签名"缓存，模型变化（DDL、模型替换、任务重启）后由
 * {@link NumberRuleService} 重建。</p>
 *
 * @author gavin
 * @since TAP-13399
 */
public final class NumberRulePlan {

    /**
     * 规则种类。
     */
    public enum Kind {
        /**
         * decimal/numeric(p,s) → 定点字符串。
         */
        DECIMAL_STRING,
        /**
         * money/smallmoney → 定点字符串。
         */
        MONEY_STRING,
        /**
         * real/float/double → JSON 数字，按 Attunity 声明精度取整（REAL4=7 / REAL8=14 位有效数字）。
         */
        FLOAT
    }

    /**
     * 单字段规则。{@link #isValid()} 为 false 时表示模型元数据缺失/非法，遇到非空值即拒绝该条消息。
     */
    public static final class FieldRule {
        private final Kind kind;
        private final String pureDataType;
        private final Integer precision;
        private final Integer scale;
        private final Integer digits;
        private final String invalidReason;

        private FieldRule(Kind kind, String pureDataType, Integer precision, Integer scale,
                          Integer digits, String invalidReason) {
            this.kind = kind;
            this.pureDataType = pureDataType;
            this.precision = precision;
            this.scale = scale;
            this.digits = digits;
            this.invalidReason = invalidReason;
        }

        static FieldRule valid(Kind kind, String pureDataType, Integer precision, Integer scale) {
            return new FieldRule(kind, pureDataType, precision, scale, null, null);
        }

        static FieldRule floatRule(String pureDataType, Integer digits) {
            return new FieldRule(Kind.FLOAT, pureDataType, null, null, digits, null);
        }

        static FieldRule invalid(String pureDataType, Integer precision, Integer scale, String reason) {
            return new FieldRule(null, pureDataType, precision, scale, null, reason);
        }

        public Kind getKind() {
            return kind;
        }

        public String getPureDataType() {
            return pureDataType;
        }

        public Integer getPrecision() {
            return precision;
        }

        public Integer getScale() {
            return scale;
        }

        public Integer getDigits() {
            return digits;
        }

        public String getInvalidReason() {
            return invalidReason;
        }

        public boolean isValid() {
            return null == invalidReason;
        }
    }

    private final String tableId;
    private final Map<String, FieldRule> rules;
    private final String signature;
    private final String description;

    private NumberRulePlan(String tableId, Map<String, FieldRule> rules, String signature, String description) {
        this.tableId = tableId;
        this.rules = Collections.unmodifiableMap(rules);
        this.signature = signature;
        this.description = description;
    }

    /**
     * 计算模型签名。字段顺序、名称、pureDataType、dataType、precision、scale 任一变化都会改变签名。
     */
    public static String signatureOf(TapTable table) {
        LinkedHashMap<String, TapField> fields = null == table ? null : table.getNameFieldMap();
        long hash = 1125899906842597L;
        int count = 0;
        if (null != fields) {
            for (Map.Entry<String, TapField> entry : fields.entrySet()) {
                TapField field = entry.getValue();
                hash = 31 * hash + Objects.hashCode(entry.getKey());
                hash = 31 * hash + Objects.hashCode(field.getPureDataType());
                hash = 31 * hash + Objects.hashCode(field.getDataType());
                hash = 31 * hash + Objects.hashCode(field.getPrecision());
                hash = 31 * hash + Objects.hashCode(field.getScale());
                count++;
            }
        }
        return count + ":" + Long.toHexString(hash);
    }

    /**
     * 按模型构建规则快照。
     */
    public static NumberRulePlan build(TapTable table, String signature) {
        LinkedHashMap<String, TapField> fields = null == table ? null : table.getNameFieldMap();
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        if (null != fields) {
            for (Map.Entry<String, TapField> entry : fields.entrySet()) {
                FieldRule rule = classify(entry.getValue());
                if (null != rule) {
                    rules.put(entry.getKey(), rule);
                }
            }
        }
        String tableId = null == table ? null : table.getId();
        return new NumberRulePlan(tableId, rules, signature, buildDescription(tableId, signature, rules));
    }

    /**
     * 类型判定：只识别定点/货币类型，其余返回 null（不处理）。
     */
    static FieldRule classify(TapField field) {
        if (null == field) {
            return null;
        }
        String pureDataType = normalize(field.getPureDataType());
        String dataType = normalize(stripParameters(field.getDataType()));
        if (null == pureDataType) {
            // 没有源类型时不能安全判定：目标 dataType 的 NUMBER 无法区分整数与定点，
            // 宁可拒绝也不静默改型（需求文档：缺少必要元数据 -> 拒绝该条消息）
            if (isDecimalLike(dataType)) {
                return FieldRule.invalid(dataType, field.getPrecision(), field.getScale(), "metadata_missing");
            }
            Integer digits = floatDigitsOf(dataType);
            return null == digits ? null : FieldRule.floatRule(dataType, digits);
        }
        String type = pureDataType;
        switch (type) {
            case "real":
            case "float4":
            case "real4":
                return FieldRule.floatRule(type, 7);
            case "float":
            case "double":
            case "float8":
            case "real8":
                return FieldRule.floatRule(type, 14);
            case "decimal":
            case "numeric":
            case "number": {
                Integer precision = field.getPrecision();
                Integer scale = field.getScale();
                if (null == precision || null == scale) {
                    return FieldRule.invalid(type, precision, scale, "metadata_missing");
                }
                if (precision <= 0 || scale < 0 || scale > precision) {
                    return FieldRule.invalid(type, precision, scale, "metadata_invalid");
                }
                return FieldRule.valid(Kind.DECIMAL_STRING, type, precision, scale);
            }
            case "money": {
                Integer precision = field.getPrecision();
                Integer scale = field.getScale();
                return FieldRule.valid(Kind.MONEY_STRING, type,
                        null == precision ? Integer.valueOf(19) : precision,
                        null == scale ? Integer.valueOf(4) : scale);
            }
            case "smallmoney": {
                Integer precision = field.getPrecision();
                Integer scale = field.getScale();
                return FieldRule.valid(Kind.MONEY_STRING, type,
                        null == precision ? Integer.valueOf(10) : precision,
                        null == scale ? Integer.valueOf(4) : scale);
            }
            default:
                return null;
        }
    }

    private static Integer floatDigitsOf(String dataType) {
        if (null == dataType) {
            return null;
        }
        switch (dataType) {
            case "real":
            case "float":
            case "float4":
            case "real4":
                return 7;
            case "double":
            case "float8":
            case "real8":
                return 14;
            default:
                return null;
        }
    }

    private static boolean isDecimalLike(String dataType) {
        return "decimal".equals(dataType) || "numeric".equals(dataType) || "number".equals(dataType);
    }

    private static String normalize(String value) {
        if (null == value) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed.toLowerCase();
    }

    private static String stripParameters(String value) {
        if (null == value) {
            return null;
        }
        int index = value.indexOf('(');
        return index > 0 ? value.substring(0, index) : value;
    }

    private static String buildDescription(String tableId, String signature, Map<String, FieldRule> rules) {
        Map<String, Object> description = new LinkedHashMap<>();
        description.put("table", tableId);
        description.put("model", signature);
        List<Map<String, Object>> items = new ArrayList<>();
        for (Map.Entry<String, FieldRule> entry : rules.entrySet()) {
            FieldRule rule = entry.getValue();
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("field", entry.getKey());
            item.put("pureDataType", rule.getPureDataType());
            item.put("precision", rule.getPrecision());
            item.put("scale", rule.getScale());
            item.put("digits", rule.getDigits());
            if (rule.isValid()) {
                item.put("action", rule.getKind() == Kind.FLOAT ? "NUMBER" : "STRING");
            } else {
                item.put("action", "REJECT");
                item.put("reason", rule.getInvalidReason());
            }
            items.add(item);
        }
        description.put("rules", items);
        return JSON.toJSONString(description);
    }

    public boolean hasActions() {
        return !rules.isEmpty();
    }

    public String getTableId() {
        return tableId;
    }

    public Map<String, FieldRule> getRules() {
        return rules;
    }

    public String getSignature() {
        return signature;
    }

    /**
     * 规则匹配记录（可查询、不含业务值）。
     */
    public String getDescription() {
        return description;
    }
}
