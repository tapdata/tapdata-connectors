# Apache Iceberg 目标端连接器

基于 **Apache Iceberg 1.12.0** 的 Tapdata 目标端连接器，支持向 **Format Version 1 / 2 / 3** 表进行全量初始化同步与持续增量（CDC）写入。

> **重要定位**：本连接器当前为**纯目标端（Write-Only）连接器**，仅提供写入与基础表管理能力，不提供作为源端的读取或 CDC 采集能力。使用前请先阅读下方的「已实现功能」「未实现功能（功能限制）」与「使用注意事项」。

## 运行要求

- **Java 17 及以上**（若引擎运行在低于 Java 17 的环境，连接测试与任务启动会报 `ICEBERG_JAVA_VERSION_UNSUPPORTED`）。
- Tapdata 引擎节点可访问目标 Catalog（`hadoop` 文件系统/HDFS/S3A 或 `hive` Metastore）。

---

## 已实现功能

| 类别 | 已实现能力 | 说明 |
| --- | --- | --- |
| **连接测试与发现** | `connectionTest`、`tableCount`、`discoverSchema` | 校验 Java 版本、配置合法性与 Catalog 连通性；默认命名空间尚无目录时返回空表列表而非报错。 |
| **数据文件格式** | **Parquet、ORC** | 节点级 `fileFormat` 指定 `parquet` / `orc`，留空则跟随已有表的 `write.format.default`；删除文件与数据文件同格式。详见下方「数据文件格式」。 |
| **表格式版本** | **Format V1 / V2 / 3** | 自动识别已有表版本并保持不变；新建表按 `defaultFormatVersion`（默认 `2`）创建。 |
| **初始同步（全量）** | V1 / V2 / V3 纯追加写入数据文件（Parquet / ORC） | 全量阶段只写 DataFile，不产生删除文件；按 `microBatchMaxRecords` 分批提交，`afterInitialSync` 触发收尾提交。 |
| **增量同步（CDC）** | V2 / V3 主键 Upsert；V1 追加写 + 操作标记 | V2 跨提交用 Equality Delete、同批去重用 Position Delete（与数据文件同格式）；V3 跨提交用 Equality Delete、同批去重自动用 **Puffin Deletion Vector**；V1 转为追加写并填充 `_tapdata_op`（`I`/`U`/`D`）与单调递增 `_tapdata_op_ts`。 |
| **主键变更处理** | 携带 `before` 镜像时自动拆分 | V2/V3 拆分为旧主键删除 + 新主键写入；V1 拆分为旧主键 `D` + 新主键 `I`（保证 `D` 序号小于 `I`）。 |
| **Catalog 与存储** | `HadoopCatalog`、`HiveCatalog`；`file://`、`hdfs://`、`s3a://` | 支持 S3A 凭据、自定义 Endpoint（如 MinIO）、Region 与 `pathStyleAccess`；HiveCatalog 支持通过 `hiveLockEnabled` 控制 `iceberg.engine.hive.lock-enabled` 及表属性 `engine.hive.lock-enabled`。 |
| **微批与定时提交** | 按条数（`microBatchMaxRecords`）+ 后台定时线程（`commitIntervalMs`） | 低流量表也能在时间窗口内自动落盘，同时释放同 `sourceLane` 上排队的心跳位点回调。 |
| **一致性与故障恢复** | V2/V3 端到端 **Exactly-Once**；V1 **At-Least-Once** | 基于多表共享 `sourceLane` 位点栅栏（`flush_offset_callback`）按到达顺序回调；重启后沿快照父链恢复最大 `tapdata.commit-seq` 并清理未提交 `pending` 文件；超时提交按结果未知处理且绝不盲目重试或删文件。 |
| **表管理** | 自动建库建表、清表、删表（含数据清理）、忽略建索引 | 建表支持自定义主键、分区（`identity`/`years`/`months`/`days`/`hours`/`bucket`/`truncate`）、表属性与路径；新建表自动开启元数据历史限制（保留最近 100 个版本）。 |
| **类型映射与准入校验** | 基础类型、Decimal(1..38)、`BIGINT UNSIGNED`、`YEAR`、`UUID`、时间/时区、V3 纳秒时间戳、`BINARY`/`FIXED`、`LIST`/`MAP`/`STRUCT` | 写入前校验源表与目标表写 Schema 兼容性、主键类型及 V2/V3 分区主键约束，不兼容在写入任何行之前失败。 |
| **停止控制与可观测性** | 不可重置停止超时预算（`stopTimeoutSeconds`）、结构化日志与全链路脱敏 | 输出提交、提交失败、启动恢复、写入拒绝、V1 重放过滤绕过等结构化日志；自动脱敏 AK/SK、URI 凭据与常见密钥字段。 |

---

## 未实现功能（功能限制）

以下能力**当前版本均未实现**，请勿依赖或预期其生效：

| 类别 | 未实现项 | 当前行为与替代建议 |
| --- | --- | --- |
| **源端读取与查询** | 全量读取（Batch Read）、增量采集（Stream Read / CDC Source）、条件查询 | 纯目标端连接器，不注册任何读能力；请通过 Spark、Flink、Trino、StarRocks 等查询引擎读取 Iceberg 表。 |
| **字段级 Schema 演进（DDL）** | 加列、删列、改列名、改列类型/属性、分区演进 | 收到字段级 DDL 事件时任务立即**粘性失败**并报 `ICEBERG_DDL_UNSUPPORTED`（绝不静默丢字段）；需人工变更目标表后再重启任务。 |
| **其他 Catalog 类型** | REST Catalog、AWS Glue、Project Nessie、JDBC Catalog、Polaris 等 | 仅支持 `hadoop` 与 `hive`，配置其他 `catalogType` 会报 `ICEBERG_CATALOG_TYPE_UNSUPPORTED`。 |
| **未打包的对象存储协议** | 阿里云 `oss://`、腾讯云 `cosn://`、GCS `gs://`、Azure `abfs://`/`abfss://` | 因未打包对应 Hadoop FileSystem 实现，配置上述 scheme 会在校验阶段直接报 `ICEBERG_CONFIG_INVALID`。 |
| **其他数据文件格式** | Avro 数据文件；删除文件采用与数据文件不同的格式 | 数据文件支持 **Parquet**（`zstd`/`snappy`/`gzip`/`lz4`/`uncompressed`）与 **ORC**（`zstd`/`snappy`/`zlib`/`lz4`/`none`）。已有表默认格式为 Avro 且未配置 `fileFormat` 时写前校验失败。 |
| **表维护作业** | 小文件合并（Compaction）、快照过期（Expire Snapshots）、孤儿文件清理、历史 Equality Delete 转 V3 Deletion Vector | 连接器只负责写入与限制元数据历史版本数，不运行表维护任务；长期 CDC 写入必须由外部作业（Spark/Flink/Amoro 等）定期维护。 |
| **无主键表与非主键分区 Upsert** | 无主键表写入；V2/V3 分区来源列不在主键内的跨分区 Upsert | 写入前必须解析出有效主键，否则报 `ICEBERG_PRIMARY_KEY_MISSING`；V2/V3 分区列不在主键内会报 `ICEBERG_PARTITION_UPSERT_UNSUPPORTED`（V1 纯追加写不受此限制）。 |
| **高阶/特殊 Iceberg 特性** | Format Version 4+；Branch / Tag 写入；V3 Row Lineage；`VARIANT` / `GEOMETRY` / `GEOGRAPHY` 列类型；V2/V3 批内主键预聚合 | V4+ 报 `ICEBERG_FORMAT_VERSION_UNSUPPORTED`；不支持的列类型在写入前报 `ICEBERG_VALUE_OUT_OF_RANGE`。 |
| **外部集成环境验证范围** | 真实 MinIO、Hive Metastore 与真实 Tapdata 引擎端到端压测 | 本仓库当前已在本地 JDK 17 完成全量单元测试（含真实 Iceberg 1.12.0 本地 HadoopCatalog 与 Parquet/DV 读写验证）；涉及真实 MinIO、HMS 锁与多源非 UTC 时区 `DATETIME` 的联调需在目标集群验收。 |

---

## 配置说明

### 连接级配置

| 配置项 | 是否必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `catalogType` | 是 | `hadoop` | 目录类型：支持 `hadoop`（文件系统 / 对象存储）与 `hive`（Hive Metastore）。 |
| `warehouse` | 是 | — | 仓库 URI，支持 `file://`、`hdfs://`、`s3a://`。 |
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
| `commitIntervalMs` | `10000` | 微批提交的最大时间间隔（毫秒），由后台定时线程触发。 |
| `commitTimeoutMs` | `60000` | 单次 Iceberg 提交等待超时上限（毫秒）。 |
| `stopTimeoutSeconds` | `180` | 停止任务时最终提交与资源关闭的总超时预算（秒，不可重置）。 |
| `fileFormat` | 空 | 数据文件格式：`parquet`、`orc`；留空表示跟随已有表的 `write.format.default`，连接器新建的表取 `tableProperties` 里的 `write.format.default`（没有则 `parquet`）。其他值报 `ICEBERG_CONFIG_INVALID`。 |
| `parquetCompressionCodec` | `zstd` | Parquet 压缩算法（`zstd`、`snappy`、`gzip`、`lz4`、`uncompressed`），只在写入 Parquet 文件时生效。 |
| `orcCompressionCodec` | `zstd` | ORC 压缩算法（`zstd`、`snappy`、`zlib`、`lz4`、`none`），对 ORC 数据文件与删除文件同时生效。ORC 的条带、块、布隆过滤器等调优项通过 `tableProperties` 传 Iceberg 原生属性（如 `write.orc.stripe-size-bytes`）。 |
| `tableProperties` | `[]` | 新建表时附加的 Iceberg 表属性（支持界面键值数组或 JSON 对象）。 |

Hadoop 3.4.3 连接对象存储时请将 `s3://`、`s3n://` 改为 `s3a://`。连接器禁用 S3A 全局缓存，避免同名桶复用其他连接的端点和凭据。

同一源通道的回调按顺序执行，前一条成功后才确认下一条。全量心跳和缺少同步阶段或位点的心跳会被忽略。

### 表级配置

在目标节点选择表级配置，可按表覆盖以下选项。分区配置的两列分别填字段名和变换，例如 `id` 和 `bucket(16)`。

| 配置项 | 说明 |
| --- | --- |
| `primaryKeys` | 手动指定主键列名列表（优先于目标表已登记的主键；为空时依次回退到目标表主键与源表主键）。 |
| `partitionSpec` | 分区字段定义（支持 `identity`、`years`、`months`、`days`、`hours`、`bucket`、`truncate`）。 |
| `location` | 覆盖该新建表的存储路径。 |
| `defaultFormatVersion` | 新建表的格式版本，兼容旧配置键 `formatVersion`。 |
| `tableProperties` | 与节点级属性合并，同名键按表级配置生效。 |

---

## 数据文件格式（Parquet / ORC）

元数据发现按请求分批返回表，支持同一库中存在 Avro 表。首次为写入加载或创建某张表时确定文件格式。外部更改表属性不会改变当前任务的写入格式，重启任务或删除后重建该表时重新确定。

| 场景 | 结果 |
| --- | --- |
| 配置了 `fileFormat` | 按配置写；与已有表的默认格式不同时输出 `iceberg_file_format_mismatch` 告警，不修改表属性。 |
| 未配置，表已存在 | 跟随表的 `write.format.default`（表没设置时为 Parquet）。 |
| 未配置，表的默认格式不是 Parquet / ORC（如 Avro） | 写前校验失败并提示显式设置 `fileFormat`（`ICEBERG_CONFIG_INVALID`）。 |
| 未配置，由连接器新建表 | 取 `tableProperties` 里的 `write.format.default`，没有则 Parquet；最终格式会登记到表属性。 |

- 删除文件（Equality Delete、版本 2 的 Position Delete）始终与数据文件同格式；表属性 `write.delete.format.default` 仅在非空且与实际格式冲突时输出 `iceberg_delete_format_ignored` 告警。版本 3 的同提交去重使用 Puffin Deletion Vector，与文件格式无关。
- 压缩编码同时覆盖数据和删除文件的压缩表属性，不修改已有表的元数据。
- **行为变化**：自支持 ORC 起，未配置 `fileFormat` 时跟随已有表；此前连接器一律写 Parquet，已有的 ORC 表里曾被写入 Parquet 文件。
- ORC 写入器每个打开的文件持有一块条带缓冲（默认 64MB），分区数很多时内存占用高于 Parquet，必要时通过 `tableProperties` 调小 `write.orc.stripe-size-bytes`。
- 由 Hive 等引擎早先写出的 ORC 文件不带 Iceberg 字段 ID，用 Spark / Flink 读取这类表时需要配置 `schema.name-mapping.default`；不影响本连接器写入。

---

## 各格式版本写入方式

- **版本 2 / 3**：全量阶段纯追加写入数据文件；增量阶段按主键执行 Upsert（跨提交使用 Equality Delete 文件；版本 2 同次提交去重使用 Position Delete（Parquet 或 ORC，与数据文件同格式），版本 3 同次提交去重自动使用 Puffin Deletion Vector）。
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

---

## 使用注意事项与已知限制

1. **必须定期运行外部表维护（特别是 V2/V3 持续 CDC）**：本连接器采用 merge-on-read 写入 Equality Delete，高频更新会产生大量小文件与删除文件，长期不维护会拖慢下游查询。请使用 Spark、Flink 或 Apache Amoro 定期执行 Compaction、Snapshot 过期与孤儿文件清理（V3 还可将历史 Equality Delete 压缩为 Deletion Vector）。
2. **初始同步不覆盖已有主键**：初始同步阶段采用纯追加写；重新全量同步前请先清表（`CLEAR TABLE`）或删表，否则会产生重复主键。
3. **写 Schema 兼容性严格校验**：写入已有表前连接器会按字段名比对源表与目标表的类型兼容性（允许合法提升如 `INT -> LONG`、`FLOAT -> DOUBLE`），若存在不兼容类型（如源 `VARCHAR` 写目标 `INT`）或缺失必填列，任务会在写入前报 `ICEBERG_BATCH_INVALID` 并粘性失败。
4. **未提供 `before` 镜像时的主键修改限制**：若源端 `UPDATE` 事件修改了主键值但未携带 `before` 镜像，连接器无法识别旧主键，会导致目标表遗留旧主键行（V2/V3）或缺少旧主键 `D` 记录（V1）。请确保源端 CDC 开启完整前镜像（如 MySQL `binlog_row_image=FULL`、PostgreSQL `REPLICA IDENTITY FULL`）。
5. **对象存储上 `HadoopCatalog` 仅支持单写者**：`HadoopCatalog` 依赖原子重命名，在 S3 等对象存储上不具备多写者并发安全保证；多任务并发写同一表请使用 `HiveCatalog`。
6. **AWS S3 与 MinIO 的 `pathStyleAccess` 差异**：`pathStyleAccess` 默认为 `true` 以开箱适配 MinIO 等自建对象存储；连接标准 AWS S3 虚拟主机风格端点时请手动设为 `false`。
7. **新建表时间戳纳秒截断与时区注意**：连接器新建表时统一映射为微秒精度（`timestamp` / `timestamptz`），亚微秒部分会被截断；已存在的 V3 `timestamp_ns` / `timestamptz_ns` 列会保留纳秒精度。在非 UTC 时区部署同步无时区 `DATETIME` 列时，建议上线前先核对一次端到端时区结果。
8. **版本 2 / 3 分区表主键约束**：对 V2/V3 分区表做增量 Upsert 时，所有分区字段来源列必须包含在主键内，否则报 `ICEBERG_PARTITION_UPSERT_UNSUPPORTED`。
9. **版本 1 增量语义为至少一次（At-Least-Once）**：V2/V3 依赖主键 Upsert 保证端到端 Exactly-Once；V1 为纯追加写且不同源连接器的 `streamOffset` 无统一全序，故障重放时仅对精确相等或纯整数标量位点去重，对 MySQL/PostgreSQL/MongoDB 等不透明源位点会输出 `iceberg_replay_filter_bypassed` 告警并放行（绝不丢数据）。使用上方窗口函数合并查询即可自动去重。
10. **不支持字段级 DDL 与粘性失败机制**：收到不支持的字段级 DDL 或任何写入/提交失败后，任务进入**粘性失败**状态，拒绝后续所有写入直至人工修复并重启任务，确保不会带着半批数据继续运行。
11. **Java 17 要求**：Apache Iceberg 1.12.0 要求运行环境为 JDK 17 或更高版本。
