# Apache Iceberg 目标端连接器

基于 **Apache Iceberg 1.12.0** 的 Tapdata 目标端连接器，支持向 **Format Version 1 / 2 / 3** 表进行全量初始化同步与持续增量（CDC）写入。

## 运行要求

- **Java 17 及以上**（若引擎运行在低于 Java 17 的环境，连接测试与任务启动会报 `ICEBERG_JAVA_VERSION_UNSUPPORTED`）。
- Tapdata 引擎节点可访问目标 Catalog（`hadoop` 文件系统/对象存储 或 `hive` Metastore）。

## 配置说明

### 连接级配置

| 配置项 | 是否必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `catalogType` | 是 | `hadoop` | 目录类型：支持 `hadoop`（文件系统 / 对象存储）与 `hive`（Hive Metastore）。 |
| `warehouse` | 是 | — | 仓库 URI，支持 `file://`、`hdfs://`、`s3a://`、`s3n://`、`s3://`。 |
| `namespace` | 否 | `default` | 默认命名空间（数据库名）。 |
| `hiveMetastoreUris` | `hive` 时必填 | — | Hive Metastore Thrift URI，多个用逗号分隔（如 `thrift://host:9083`）。 |
| `hiveLockEnabled` | 否 | `true` | 若 Metastore 不支持锁机制，设为 `false`。 |
| `accessKey` / `secretKey` | 按需 | — | 对象存储凭据（所有日志与异常消息均自动脱敏，不输出明文）。 |
| `endpoint` / `region` / `pathStyleAccess` | 按需 | `pathStyleAccess=true` | 对象存储访问端点、区域及 Path-Style 开关（MinIO 保持 `true`，AWS S3 虚拟主机域名可设为 `false`）。 |

### 节点级配置

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `defaultFormatVersion` | `2` | 新建表的默认格式版本（`1`、`2`、`3`）。已有表保留原有格式版本不修改。 |
| `v1OperationField` | `_tapdata_op` | 版本 1 表的操作类型标记列（`I` / `U` / `D`）。 |
| `v1OperationOrderField` | `_tapdata_op_ts` | 版本 1 表的单调排序辅助列（`BIGINT`，编码 `(commitSeq << 24) \| rowIndex`）；留空表示关闭。 |
| `microBatchMaxRecords` | `5000` | 单次微批提交的最大记录数（正整数，上限 `16777216`）。 |
| `commitIntervalMs` | `10000` | 微批提交的最大时间间隔（毫秒）。 |
| `commitTimeoutMs` | `60000` | 单次 Iceberg 提交等待超时上限（毫秒）。 |
| `stopTimeoutSeconds` | `180` | 停止任务时最终提交与资源关闭的总超时预算（秒，不可重置）。 |
| `parquetCompressionCodec` | `zstd` | Parquet 压缩算法（`zstd`、`snappy`、`gzip`、`lz4`、`uncompressed`）。 |
| `tableProperties` | `{}` | 新建表时附加的 Iceberg 表属性。 |

### 表级配置

| 配置项 | 说明 |
| --- | --- |
| `primaryKeys` | 手动指定主键列名列表（优先于目标表已登记的主键；为空时依次回退到目标表主键与源表主键）。 |
| `partitionSpec` | 分区字段定义（支持 `identity`、`years`、`months`、`days`、`hours`、`bucket`、`truncate`）。 |
| `location` | 覆盖该新建表的存储路径。 |

## 各格式版本写入方式

- **版本 2 / 3**：全量阶段纯追加写入 Parquet 数据文件；增量阶段按主键执行 Upsert（使用 Equality Delete 文件；版本 3 同次提交内去重自动使用 Puffin Deletion Vector）。
- **版本 1**：由于 Iceberg V1 不支持行级删除文件，增量阶段的插入、更新、删除全部转换为追加写入，并自动填充 `_tapdata_op`（`I`/`U`/`D`）与单调递增的 `_tapdata_op_ts`。

### 版本 1 表的下游合并读取查询

下游查询引擎可通过窗口函数按主键取最新状态并过滤已删除记录：

```sql
WITH ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY id
      ORDER BY _tapdata_op_ts DESC
    ) AS rn
  FROM my_catalog.my_db.my_v1_table
)
SELECT *
FROM ranked
WHERE rn = 1 AND _tapdata_op <> 'D';
```

请将 `id` 替换为实际主键列（复合主键逗号分隔），若修改过标记列或排序列名请同步替换。

## 已知限制

1. **初始同步不覆盖已有主键**：初始同步阶段采用纯追加写；重新全量同步前请先清表（`CLEAR TABLE`）或删表，否则会产生重复主键。
2. **新建表时间戳纳秒截断**：连接器新建表时统一映射为微秒精度（`timestamp` / `timestamptz`），亚微秒部分会被截断；若目标表为已存在的 V3 表且字段类型为 `timestamp_ns` / `timestamptz_ns`，则会完整保留纳秒精度。
3. **未提供 `before` 镜像时的主键修改限制**：若源端 `UPDATE` 事件修改了主键值但未携带 `before` 镜像，连接器无法删除旧主键对应的行（V2/V3）或追加旧主键的 `D` 记录（V1）。
4. **对象存储上 `HadoopCatalog` 仅支持单写者**：`HadoopCatalog` 依赖原子重命名，在 S3 / OSS / COS 等对象存储上不具备多写者并发安全保证；多任务并发写同一表请使用 `HiveCatalog`。
5. **Java 17 要求**：Apache Iceberg 1.12.0 要求运行环境为 JDK 17 或更高版本。
6. **不支持字段级 DDL 演进**：收到加字段、删字段、改字段名、改字段属性等 DDL 事件时，任务会立即粘性失败并报 `ICEBERG_DDL_UNSUPPORTED`；支持建表、删表、清表及忽略建索引事件。
7. **版本 2 / 3 分区表主键约束**：对已分区或配置的分区 V2/V3 表做增量 Upsert 时，所有分区字段来源列必须包含在主键内，否则报 `ICEBERG_PARTITION_UPSERT_UNSUPPORTED`。
8. **版本 1 增量语义为至少一次（At-Least-Once）**：版本 2 / 3 依赖主键 Upsert 保证端到端 Exactly-Once；版本 1 因采用追加写且 Tapdata 不同源连接器的 `streamOffset` 无统一全序，故障重放时仅对精确相等或纯整数标量位点去重，对 MySQL/PostgreSQL/MongoDB 等不透明源位点会输出 `iceberg_replay_filter_bypassed` 告警并放行（绝不丢数据）。使用上方 `ROW_NUMBER() OVER (PARTITION BY <主键> ORDER BY _tapdata_op_ts DESC)` 合并查询即可自动消除重放产生的重复行。
