package io.tapdata.kafka.schema_mode.numberrule;

/**
 * 数值规则无法安全转换时抛出：调用方应拒绝写出该条消息，并进入既有写入错误处理流程。
 *
 * <p>异常信息包含表、字段、源类型、精度、小数位与原因，<b>不包含业务原值</b>。</p>
 *
 * @author gavin
 * @since TAP-13399
 */
public class NumberRuleViolationException extends RuntimeException {

    private final String taskId;
    private final String tableId;
    private final String fieldName;
    private final String pureDataType;
    private final Integer precision;
    private final Integer scale;
    private final String reason;

    public NumberRuleViolationException(String taskId, String tableId, String fieldName, String pureDataType,
                                        Integer precision, Integer scale, String reason) {
        super(String.format("attunity-number-rule violation: task=%s table=%s field=%s pureDataType=%s precision=%s scale=%s action=REJECT reason=%s",
                taskId, tableId, fieldName, pureDataType, precision, scale, reason));
        this.taskId = taskId;
        this.tableId = tableId;
        this.fieldName = fieldName;
        this.pureDataType = pureDataType;
        this.precision = precision;
        this.scale = scale;
        this.reason = reason;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getTableId() {
        return tableId;
    }

    public String getFieldName() {
        return fieldName;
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

    public String getReason() {
        return reason;
    }
}
