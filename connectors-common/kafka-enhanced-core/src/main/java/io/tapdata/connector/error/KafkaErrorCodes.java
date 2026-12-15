package io.tapdata.connector.error;

import io.tapdata.exception.TapExClass;
import io.tapdata.exception.TapExCode;

/**
 * @author samuel
 * @Description
 * @create 2025-04-14 17:57
 **/
@TapExClass(
		code = 40,
		module = "kafka_enhanced",
		describe = "Kafka Error Codes",
		prefix = "KAFKA"
)
public interface KafkaErrorCodes {
	@TapExCode(
			describe = "Invalid Topic name",
			describeCN = "错误的Topic名称",
			solution = "Please check whether it is legal based on the following conditions\n - Illegal characters: /,\\, space, #, *,,?,',\":,;, @,!, $,%, %, ^, &, (,), +, =, {,}, [,], <,>, ~" +
					"\n - Length limit: The maximum length of the Topic name is 249 characters\n - Forbidden name: The Topic name cannot be . or ..\n - Case sensitive: The Topic name is case sensitive, for example, MyTopic and mytopic are considered different Topics" +
					"\n - Internal Topic Naming: Topic names starting with double underscore __ (such as __consumer_offsets) are usually regarded as internal use by Kafka, and user-defined use is not recommended." +
					"\n - Avoid mixing . and _: Since Kafka replaces . with _ when naming metrics internally, using these two characters can lead to naming conflicts",
			solutionCN = "请根据以下条件检查是否合法\n - 非法字符：/、\\、空格、#、*、,、?、'、\"、:、;、@、!、$、%、^、&、(、)、+、=、{、}、[、]、<、>、~" +
					"\n - 长度限制：Topic 名称的最大长度为 249 个字符\n - 禁止名称：Topic 名称不能为 . 或 ..\n - 大小写敏感：Topic 名称是大小写敏感的，例如 MyTopic 和 mytopic 被视为不同的 Topic" +
					"\n - 内部 Topic 命名：以双下划线 __ 开头的 Topic 名称（如 __consumer_offsets）通常被 Kafka 视为内部使用，不建议用户自定义使用" +
					"\n - 避免混用 . 和 _：由于 Kafka 在内部监控指标命名时会将 . 替换为 _，因此同时使用这两个字符可能导致命名冲突",
			dynamicDescription = "The topic currently used: {}",
			dynamicDescriptionCN = "当前使用的topic：{}"
	)
	String INVALID_TOPIC = "40001";

	@TapExCode(
			describe = "Unsupported event types",
			describeCN = "不支持的事件类型",
			dynamicDescription = "Event type: {}",
			dynamicDescriptionCN = "事件类型: {}"
	)
	String DEBEZIUM_NOT_SUPPORT_EVENT = "40002";

	@TapExCode(
			describe = "Kafka Connection Common Error",
			describeCN = "Kafka连接通用错误",
			solution = "Please carefully read the error exception stack information and investigate whether there are any abnormalities in the Kafka connection information",
			solutionCN = "请仔细阅读错误异常栈信息，排查kafka的连接信息是否有异常",
			dynamicDescription = "Error: {}",
			dynamicDescriptionCN = "错误信息: {}"
	)
	String KAFKA_COMMON_ERROR = "40003";

	@TapExCode(
			describe = "Kafka Timeout",
			describeCN = "Kafka连接超时",
			solution = "Please check whether the Kafka connection information is correct, and check whether the network connection is normal",
			solutionCN = "请检查kafka连接信息是否正确，并检查网络连接是否正常",
			dynamicDescription = "The topic currently used: {}",
			dynamicDescriptionCN = "当前使用的topic：{}",
			recoverable = true
	)
	String TIME_OUT = "40004";

	@TapExCode(
			describe = "Check the Message script on the Kafka target",
			describeCN = "请检查 Kafka 目标节点的“消息生成脚本”",
			dynamicDescription = "{}",
			dynamicDescriptionCN = "{}",
			solution = "Set the message body (value) to the data you want to send. If needed, use a key-value object for header and an integer for partition.",
			solutionCN = "请用 value 指定消息正文。如需指定消息头（header），请使用键值对象。分区号（partition）请填写整数。要发送当前记录，可写成 return { value: record.data };",
			recoverable = false
	)
	String INVALID_PROCESS_SCRIPT_RESULT = "40005";
}
