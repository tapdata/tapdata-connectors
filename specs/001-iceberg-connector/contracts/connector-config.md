# 契约：连接器配置（spec.json）

连接器通过 `src/main/resources/spec.json` 向引擎声明配置项与能力。字段结构沿用 `paimon-plus-connector/src/main/resources/spec.json`。

## 引擎能力声明（`configOptions.capabilities`）

`spec.json` 的 `configOptions.capabilities` 必须声明：

```json
[
  { "id": "flush_offset_callback" }
]
```

说明：未声明 `flush_offset_callback` 时，引擎不会把位点推进权移交给连接器的 `flushOffsetCallback`，先提交后确认位点（FR-011）将失效。

## 连接级配置

| 键 | 类型 | 必填 | 默认 | 约束 |
| --- | --- | --- | --- | --- |
| `catalogType` | enum | 是 | `hadoop` | 取值 `hadoop`、`hive`；其他值在连接测试时失败：`ICEBERG_CATALOG_TYPE_UNSUPPORTED` |
| `warehouse` | string | 是 | — | 仅支持 `file://`、`hdfs://`、`s3a://`。旧的 `s3://` 和 `s3n://` 请改为 `s3a://` |
| `hiveMetastoreUris` | string | `catalogType=hive` 时必填 | — | Thrift URI，逗号分隔；缺失或为空时 `ICEBERG_CONFIG_INVALID` |
| `hiveLockEnabled` | boolean | 否 | `true` | Metastore 不支持锁时设为 `false` |
| `accessKey` / `secretKey` / `endpoint` / `region` | string | 对象存储视情况 | — | 沿用引擎现有文件存储配置方式；日志与异常消息严禁输出密钥 |

## 节点级配置

| 键 | 类型 | 默认 | 约束 |
| --- | --- | --- | --- |
| `defaultFormatVersion` | enum | `2` | 取值 `1`、`2`、`3`；只影响连接器新建的表；其他值 `ICEBERG_CONFIG_INVALID` |
| `v1OperationField` | string | `_tapdata_op` | 非空；为空时 `ICEBERG_CONFIG_INVALID` |
| `v1OperationOrderField` | string | `_tapdata_op_ts` | 空串表示关闭；开启时不得与 `v1OperationField` 同名，否则 `ICEBERG_OPERATION_FIELD_CONFLICT` |
| `microBatchMaxRecords` | int | `5000` | 正整数；拒绝 0、负数、溢出（`ICEBERG_CONFIG_INVALID`）；上限不超过 `16_777_216`（`1 << 24`，保证 V1 `_tapdata_op_ts` 编码不溢出） |
| `commitIntervalMs` | int | `10000` | 正整数（`ICEBERG_CONFIG_INVALID`） |
| `commitTimeoutMs` | int | `60000` | 正整数（`ICEBERG_CONFIG_INVALID`） |
| `stopTimeoutSeconds` | int | `180` | 正整数（`ICEBERG_CONFIG_INVALID`） |
| `tableProperties` | object 或键值数组 | `[]` | 追加到新建表的表属性 |
| `parquetCompressionCodec` | enum | `zstd` | 写入时临时覆盖，不改表属性；非法值 `ICEBERG_CONFIG_INVALID` |
| `fileFormat` | enum | 空 | `parquet`、`orc` 或空（跟随已有表的 `write.format.default`；新建表取 `tableProperties` 里的值，没有则 `parquet`）；其他值，或未指定而已有表的默认格式不受支持时 `ICEBERG_CONFIG_INVALID`（Spec FR-028–FR-030、§23.2） |
| `orcCompressionCodec` | enum | `zstd` | 取值 `zstd`、`snappy`、`zlib`、`lz4`、`none`；写入时临时覆盖 `write.orc.compression-codec` 和 `write.delete.orc.compression-codec`，不改表属性；非法值 `ICEBERG_CONFIG_INVALID`；默认值待 O-7 确认 |

## 表级配置（按物理表覆盖）

目标节点通过 `configOptions.node` 的 `"x-tableConfigScope": ["target"]` 开启表级配置。以下字段在 `node.properties` 标记 `"x-perTable": true`，表级值来自 `tableNodeConfig[表名]`。

| 键 | 类型 | 约束 |
| --- | --- | --- |
| `primaryKeys` | `string[]` | 为空时取目标表已登记的主键 |
| `partitionSpec` | `object[]` | 每项含字段名与变换：`identity`、`years`、`months`、`days`、`hours`、`bucket(n, col)`、`truncate(n, col)` |
| `location` | string | 覆盖该表的位置，空白使用目录默认路径 |
| `defaultFormatVersion` | int | 使用表级值或继承节点值。兼容旧键 `formatVersion`，两者均有值时旧键优先 |
| `tableProperties` | object 或键值数组 | 与节点属性合并，表级同名键优先 |

## 配置校验

所有必填项、枚举项与数值配置在连接测试或任务启动时校验：数值项必须为正整数，枚举项仅接受上表取值，校验失败统一抛 `ICEBERG_CONFIG_INVALID`（目录类型不支持抛 `ICEBERG_CATALOG_TYPE_UNSUPPORTED`），不等到写入阶段暴露（FR-025）。
