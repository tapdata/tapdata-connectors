# 契约：错误码与日志事件

## 错误码

错误码常量定义在 `exception/IcebergErrorCode.java`，异常类型为 `IcebergConnectorException`。

| 错误码 | 含义 | 报告时机 |
| --- | --- | --- |
| `ICEBERG_CATALOG_TYPE_UNSUPPORTED` | 未知目录类型 | 连接测试、启动 |
| `ICEBERG_CONFIG_INVALID` | 必填配置缺失、数值非正整数/超上限或枚举取值非法 | 连接测试、启动 |
| `ICEBERG_CATALOG_UNAVAILABLE` | 无法连接目录或文件系统 | 连接测试、运行中 |
| `ICEBERG_JAVA_VERSION_UNSUPPORTED` | 运行环境 Java 版本低于 17 | 连接测试、启动 |
| `ICEBERG_TABLE_NOT_FOUND` | 目标表不存在且不允许自动建表 | 启动、运行中 |
| `ICEBERG_FORMAT_VERSION_UNSUPPORTED` | 目标表格式版本不是 1、2、3 | 启动、建表 |
| `ICEBERG_PRIMARY_KEY_MISSING` | 找不到主键 | 启动、建表 |
| `ICEBERG_PRIMARY_KEY_INVALID` | 主键列类型不合法（浮点型、复合嵌套类型）或主键值为空 | 启动、建表、运行中 |
| `ICEBERG_PARTITION_UPSERT_UNSUPPORTED` | 版本 2/3 分区表分区字段来源列不在主键内 | 启动、建表 |
| `ICEBERG_OPERATION_FIELD_CONFLICT` | 版本 1 标记列或排序辅助列与源字段同名，或两列互相同名 | 启动、建表 |
| `ICEBERG_DDL_UNSUPPORTED` | 收到不支持的 DDL 事件 | 运行中 |
| `ICEBERG_BATCH_INVALID` | 批次跨表、混杂同步阶段或写入 schema 与表不兼容 | 运行中 |
| `ICEBERG_OFFSET_MISSING` | 增量事件缺 `nodeIds`、未绑定位点回调或带位点的增量心跳缺通道或时间戳 | 运行中 |
| `ICEBERG_IMAGE_MISSING` | 更新或删除事件缺少必需的镜像 | 运行中 |
| `ICEBERG_VALUE_OUT_OF_RANGE` | 数值溢出目标类型、Decimal 精度超 38 位或 TIME 超出当日 24 小时范围 | 运行中 |
| `ICEBERG_WRITE_FAILED` | 写数据文件或删除文件失败 | 运行中 |
| `ICEBERG_COMMIT_FAILED` | 提交被明确拒绝 | 运行中 |
| `ICEBERG_COMMIT_OUTCOME_UNKNOWN` | 提交结果未知（含等待超时） | 运行中 |
| `ICEBERG_OFFSET_CALLBACK_FAILED` | 位点回调失败 | 运行中 |
| `ICEBERG_STATE_CORRUPTED` | 连接器状态无法解析、版本不匹配、提交者变化或序号倒退 | 启动、运行中 |

## 异常到提交结果的映射

| Iceberg 抛出 | 提交结果 | 错误码 |
| --- | --- | --- |
| `CommitStateUnknownException` | `OUTCOME_UNKNOWN` | `ICEBERG_COMMIT_OUTCOME_UNKNOWN` |
| `CommitFailedException`、`ValidationException`、`AlreadyExistsException`、`NoSuchTableException` | `FAILED` | `ICEBERG_COMMIT_FAILED` |
| 写 manifest 或上传时的 `IOException` / `RuntimeIOException` | `FAILED` | `ICEBERG_COMMIT_FAILED` |
| 连接器等待超过 `commitTimeoutMs` | `OUTCOME_UNKNOWN` | `ICEBERG_COMMIT_OUTCOME_UNKNOWN` |

## 日志事件

通过引擎 `Log` 输出，一行一条，键值成对。所有日志消息与异常文本必须对对象存储 `accessKey`、`secretKey` 等凭据脱敏，严禁明文输出（FR-026）。

| 事件 | 字段 |
| --- | --- |
| `iceberg_commit` | `table`、`formatVersion`、`seq`、`dataFiles`、`deleteFiles`、`records`、`bytes`、`durationMs`、`trigger`（`size` / `time` / `final` / `ddl`）、`fileFormat`（`parquet` / `orc`，2026-12-19 增补） |
| `iceberg_commit_failure` | `table`、`seq`、`errorCode`、`message`（脱敏） |
| `iceberg_recover` | `table`、`startSeq`、`removedFiles` |
| `iceberg_write_rejected` | `table`、`errorCode`、`batchSize` |
| `iceberg_file_format_mismatch` | `table`、`configuredFormat`、`tableFormat`；连接配置的格式与已有表的默认格式不一致，按配置写（2026-12-19 增补，告警） |
| `iceberg_delete_format_ignored` | `table`、`deleteFormat`、`fileFormat`。新建或首次为写入加载表时遇到非空且冲突的删除格式，删除文件跟随数据文件格式（2026-12-19 增补，告警） |
| `iceberg_file_format_overridden` | `table`、`propertyFormat`、`fileFormat`；新建表时显式配置的 `fileFormat` 盖过了 `tableProperties` 里的 `write.format.default`（2026-12-19 增补，告警） |
| `iceberg_replay_filter_bypassed` | `sourceLane`、`reason`（`non_comparable_offset`，V1 遇到不透明源位点时按 FR-016 降级为 At-Least-Once 告警放行） |
