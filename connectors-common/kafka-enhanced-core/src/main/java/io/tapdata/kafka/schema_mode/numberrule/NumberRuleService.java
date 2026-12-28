package io.tapdata.kafka.schema_mode.numberrule;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.kafka.IKafkaService;
import io.tapdata.kafka.KafkaConfig;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 数值类型输出规则的执行入口。
 *
 * <p>职责：</p>
 * <ol>
 *   <li>从节点/连接配置解析规则开关（{@code numberOutputRule}，默认 DEFAULT）；</li>
 *   <li>按"表 + 模型签名"缓存 {@link NumberRulePlan}，模型变化时重建；</li>
 *   <li>对 INSERT/UPDATE/DELETE 事件做<b>副本</b>转换：只转换实际携带且非空的字段，
 *       不影响原事件、Key 与路由。</li>
 * </ol>
 *
 * <p>未启用时 {@link #apply(TapTable, TapEvent)} 直接返回原事件，零拷贝、零遍历。</p>
 *
 * @author gavin
 * @since TAP-13399
 */
public class NumberRuleService {

    /**
     * 节点配置项：数值类型输出规则（DEFAULT / ATTUNITY）。
     */
    public static final String CONFIG_KEY = "numberOutputRule";

    private static final String UNKNOWN_TASK = "unknown";

    private final Log log;
    private final boolean enabled;
    private final String taskId;
    private final Map<String, CachedPlan> planCache = new ConcurrentHashMap<>();

    public NumberRuleService(IKafkaService kafkaService) {
        this(resolveRule(kafkaService.getConfig()).attunity(), kafkaService.getLog(),
                resolveTaskId(kafkaService.getConfig()));
    }

    NumberRuleService(boolean enabled, Log log) {
        this(enabled, log, "test");
    }

    NumberRuleService(boolean enabled, Log log, String taskId) {
        this.enabled = enabled;
        this.log = log;
        this.taskId = null == taskId || taskId.trim().isEmpty() ? UNKNOWN_TASK : taskId;
        if (enabled && null != log) {
            log.info("[attunity-number-rule] enabled: task=" + this.taskId
                    + " decimal/numeric/money/smallmoney will be written as strings");
        }
    }

    static String resolveTaskId(KafkaConfig config) {
        if (null == config) {
            return UNKNOWN_TASK;
        }
        try {
            String id = config.getStateMapFirstConnectorId();
            return null == id || id.trim().isEmpty() ? UNKNOWN_TASK : id;
        } catch (Exception e) {
            return UNKNOWN_TASK;
        }
    }

    static NumberOutputRule resolveRule(KafkaConfig config) {
        if (null == config) {
            return NumberOutputRule.DEFAULT;
        }
        String value = config.nodeConfigGet(CONFIG_KEY, null);
        if (StringUtils.isBlank(value)) {
            value = config.connectionConfigGet(CONFIG_KEY, null);
        }
        return NumberOutputRule.from(value);
    }

    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 返回最近一次构建的规则记录；无记录时返回空串。用于排查"为什么这个字段变成了字符串"。
     */
    public String describe(String tableId) {
        if (null == tableId) {
            return "";
        }
        CachedPlan cached = planCache.get(tableId);
        return null == cached ? "" : "task=" + taskId + " " + cached.plan.getDescription();
    }

    /**
     * 生成"用于序列化"的事件副本。未启用、无规则或无需转换时返回原事件。
     *
     * @throws NumberRuleViolationException 元数据缺失、类型冲突、需要舍入或超精度时抛出，调用方应拒绝该条消息
     */
    public TapEvent apply(TapTable table, TapEvent event) {
        if (!enabled || null == table || null == event) {
            return event;
        }
        if (event instanceof TapInsertRecordEvent) {
            TapInsertRecordEvent source = (TapInsertRecordEvent) event;
            NumberRulePlan plan = planOf(table);
            if (!plan.hasActions() || !needsConversion(plan, source.getAfter())) {
                return event;
            }
            TapInsertRecordEvent copy = new TapInsertRecordEvent();
            source.clone(copy);
            convertInPlace(plan, copy.getAfter());
            return copy;
        }
        if (event instanceof TapUpdateRecordEvent) {
            TapUpdateRecordEvent source = (TapUpdateRecordEvent) event;
            NumberRulePlan plan = planOf(table);
            if (!plan.hasActions()
                    || (!needsConversion(plan, source.getBefore()) && !needsConversion(plan, source.getAfter()))) {
                return event;
            }
            TapUpdateRecordEvent copy = new TapUpdateRecordEvent();
            source.clone(copy);
            convertInPlace(plan, copy.getBefore());
            convertInPlace(plan, copy.getAfter());
            return copy;
        }
        if (event instanceof TapDeleteRecordEvent) {
            TapDeleteRecordEvent source = (TapDeleteRecordEvent) event;
            NumberRulePlan plan = planOf(table);
            if (!plan.hasActions() || !needsConversion(plan, source.getBefore())) {
                return event;
            }
            TapDeleteRecordEvent copy = new TapDeleteRecordEvent();
            source.clone(copy);
            convertInPlace(plan, copy.getBefore());
            return copy;
        }
        return event;
    }

    private NumberRulePlan planOf(TapTable table) {
        String tableId = table.getId();
        String signature = NumberRulePlan.signatureOf(table);
        CachedPlan cached = planCache.get(tableId);
        if (null != cached && cached.signature.equals(signature)) {
            return cached.plan;
        }
        NumberRulePlan plan = NumberRulePlan.build(table, signature);
        planCache.put(tableId, new CachedPlan(signature, plan));
        if (null != log) {
            log.info("[attunity-number-rule] task=" + taskId + " " + plan.getDescription());
        }
        return plan;
    }

    private boolean needsConversion(NumberRulePlan plan, Map<String, Object> row) {
        if (null == row || row.isEmpty()) {
            return false;
        }
        for (String field : plan.getRules().keySet()) {
            if (row.containsKey(field) && null != row.get(field)) {
                return true;
            }
        }
        return false;
    }

    private void convertInPlace(NumberRulePlan plan, Map<String, Object> row) {
        if (null == row || row.isEmpty()) {
            return;
        }
        for (Map.Entry<String, NumberRulePlan.FieldRule> entry : plan.getRules().entrySet()) {
            String field = entry.getKey();
            // 事件中缺失的字段不补齐
            if (!row.containsKey(field)) {
                continue;
            }
            Object value = row.get(field);
            // 显式 null 保持 null，不做转换
            if (null == value) {
                continue;
            }
            row.put(field, convert(plan.getTableId(), field, value, entry.getValue()));
        }
    }

    private Object convert(String tableId, String field, Object value, NumberRulePlan.FieldRule rule) {
        if (!rule.isValid()) {
            throw new NumberRuleViolationException(taskId, tableId, field, rule.getPureDataType(),
                    rule.getPrecision(), rule.getScale(), rule.getInvalidReason());
        }
        if (rule.getKind() == NumberRulePlan.Kind.FLOAT) {
            if (!(value instanceof Number)) {
                throw new NumberRuleViolationException(taskId, tableId, field, rule.getPureDataType(),
                        rule.getPrecision(), rule.getScale(), "type_conflict");
            }
            return formatFloat(tableId, field, (Number) value, rule);
        }
        if (!(value instanceof BigDecimal || value instanceof BigInteger || value instanceof Integer
                || value instanceof Long || value instanceof Short || value instanceof Byte)) {
            // 字符串、Float/Double 等一律视为类型冲突，避免隐式解析或浮点中转
            throw new NumberRuleViolationException(taskId, tableId, field, rule.getPureDataType(),
                    rule.getPrecision(), rule.getScale(), "type_conflict");
        }
        BigDecimal decimal = value instanceof BigDecimal
                ? (BigDecimal) value
                : new BigDecimal(value.toString());
        int scale = rule.getScale();
        if (decimal.scale() > scale) {
            try {
                decimal = decimal.setScale(scale, RoundingMode.UNNECESSARY);
            } catch (ArithmeticException e) {
                throw new NumberRuleViolationException(taskId, tableId, field, rule.getPureDataType(),
                        rule.getPrecision(), rule.getScale(), "rounding_required");
            }
        } else if (decimal.scale() < scale) {
            // 补零到源 scale，保留尾零
            decimal = decimal.setScale(scale);
        }
        int integerDigits = decimal.precision() - decimal.scale();
        if (integerDigits > rule.getPrecision() - scale) {
            throw new NumberRuleViolationException(taskId, tableId, field, rule.getPureDataType(),
                    rule.getPrecision(), rule.getScale(), "precision_overflow");
        }
        return decimal.toPlainString();
    }

    /**
     * Attunity 声明 REAL4 为 7 位、REAL8 为 14 位有效数字：按该精度取整后输出未加引号的数字文本。
     */
    private Object formatFloat(String tableId, String field, Number value, NumberRulePlan.FieldRule rule) {
        double doubleValue = value.doubleValue();
        if (!Double.isFinite(doubleValue)) {
            if (null != log) {
                log.warn("[attunity-number-rule] task=" + taskId + " table=" + tableId + " field=" + field
                        + " non-finite float value is written as null");
            }
            return null;
        }
        int digits = null == rule.getDigits() ? 14 : rule.getDigits();
        BigDecimal decimal = new BigDecimal(Double.toString(doubleValue))
                .round(new MathContext(digits, RoundingMode.HALF_UP))
                .stripTrailingZeros();
        return new AttunityRawNumber(decimal.toString());
    }

    private static final class CachedPlan {
        private final String signature;
        private final NumberRulePlan plan;

        private CachedPlan(String signature, NumberRulePlan plan) {
            this.signature = signature;
            this.plan = plan;
        }
    }
}
