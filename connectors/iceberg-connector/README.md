# Tapdata Apache Iceberg Connector (`iceberg-connector`)

基于 **Apache Iceberg 1.12.0** 的 Tapdata **目标端（Write-Only）**连接器，支持向 **Format Version 1 / 2 / 3** 表进行全量初始化同步与持续增量（CDC）写入，运行在 Tapdata 引擎内，不依赖 Flink 运行时。

- 界面内置中文文档：[src/main/resources/docs/iceberg_zh_CN.md](src/main/resources/docs/iceberg_zh_CN.md)
- 界面内置英文文档：[src/main/resources/docs/iceberg_en_US.md](src/main/resources/docs/iceberg_en_US.md)
- 设计规格与错误码契约：[specs/001-iceberg-connector/spec.md](../../specs/001-iceberg-connector/spec.md)、[error-codes.md](../../specs/001-iceberg-connector/contracts/error-codes.md)

---

## 功能状态总览

### 已实现功能

- **连接测试与元数据发现**：`connectionTest`（校验 Java 17+、配置合法性、Catalog 连通性）、`tableCount`、`discoverSchema`（按 `tableSize` 分批返回，发现 Avro 等表时不做写前校验）。
- **多表格式版本写入（V1 / V2 / V3）**：
  - **全量初始同步**：V1 / V2 / V3 统一纯追加写数据文件（Parquet 或 ORC），无删除文件；`afterInitialSync` 触发最终提交。
  - **V2 持续 CDC（Upsert）**：跨提交写 Equality Delete，同批同主键去重写 Position Delete（删除文件与数据文件同格式），端到端 **Exactly-Once**。
  - **V3 持续 CDC（Upsert）**：跨提交写 Equality Delete，同批同主键去重自动写 **Puffin Deletion Vector**，支持已存在 V3 表的 `timestamp_ns` / `timestamptz_ns` 纳秒精度列，端到端 **Exactly-Once**。
  - **V1 持续 CDC（Append + 标记列）**：插入/更新/删除统一转为追加写，自动填充 `_tapdata_op`（`I`/`U`/`D`）与单调递增 `_tapdata_op_ts`（`(commitSeq << 24) | rowIndex`），语义为 **At-Least-Once**（需下游窗口函数按主键合并）。
  - **主键变更处理**：源端 `UPDATE` 携带 `before` 镜像且主键变化时，V2/V3 自动拆为旧主键删除 + 新主键写入，V1 自动拆为旧主键 `D` + 新主键 `I`。
- **数据文件格式 Parquet / ORC**：节点级 `fileFormat` 可指定 `parquet` 或 `orc`；留空则跟随已有表的 `write.format.default`。删除文件始终与数据文件同格式；两种格式下 V1 / V2 / V3 的全部写入能力一致。压缩可分别用 `parquetCompressionCodec`、`orcCompressionCodec` 配置。
- **Catalog 与存储**：
  - `HadoopCatalog` 与 `HiveCatalog`（支持 `hiveLockEnabled` 控制 `iceberg.engine.hive.lock-enabled` 及新建表 `engine.hive.lock-enabled`）。
  - 支持 `file://`、`hdfs://`、`s3a://`（含自定义 `endpoint`、`region`、`pathStyleAccess` 与 MinIO 适配）。
  - Hadoop 3.4.3 的对象存储请使用 `s3a://`。旧的 `s3://` 和 `s3n://` 会被拒绝。禁用 S3A 全局客户端缓存以隔离同名桶的不同端点与凭据。
- **目标节点表级配置**：可按表覆盖 `primaryKeys`、`partitionSpec`、`location`、`tableProperties` 和 `defaultFormatVersion`。分区编辑器的两列分别填列名和变换，例如 `id` 和 `bucket(16)`。
- **微批、定时提交与多表位点屏障**：
  - 同一通道的提交与心跳回调严格串行，前一条成功后才推进下一条。缺少阶段或位点的心跳与全量心跳直接忽略。
  - 支持按条数（`microBatchMaxRecords`）与后台定时线程（`commitIntervalMs`）触发提交，低流量表数据与同 `sourceLane` 心跳位点不会滞留。
  - 基于 `flush_offset_callback` 实现多表共享通道位点按序回调；重启后沿快照父链恢复最大 `tapdata.commit-seq`（R2）并清理未提交 `pending` 文件（R3）；提交超时/结果未知按 `ICEBERG_COMMIT_OUTCOME_UNKNOWN` 保留现场且绝不盲目重试。
- **表管理**：自动建库建表（支持主键、7 种分区转换、`KeyValueEditor` 或 JSON 表属性、自定义路径、自动保留最近 100 个元数据历史版本）、`clearTable`（V1/V2/V3 含 DV 完整清表且保留 schema/分区/属性）、`dropTable`（purge 清理数据与状态）、忽略 `createIndex`。
- **写前准入校验与可观测性**：写入前校验源/目标写 Schema 兼容性、主键优先级（配置 `primaryKeys` > 表已登记主键 > 源表主键）、V2/V3 分区来源列必须在主键内、支持 `TapYear` / `UUID` / `DATE` / `TIME` / `TIMESTAMP` / 嵌套集合与结构类型；支持不可重置的 `stopTimeoutSeconds` 停止预算、4 类结构化日志与 AK/SK/URI 凭据全链路脱敏。

### 未实现功能（功能限制）

- **不支持作为源端读取**：无 Batch Read、无 Stream Read / CDC 采集、无条件查询能力。
- **不支持字段级 DDL 自动演进**：收到加列、删列、改列名、改列属性等 DDL 时任务直接进入粘性失败并报 `ICEBERG_DDL_UNSUPPORTED`（不做静默忽略）；不支持分区演进。
- **不支持以下 Catalog**：REST Catalog、AWS Glue、Project Nessie、JDBC Catalog、Polaris 等（当前仅支持 `hadoop`、`hive`）。
- **不支持未打包的云存储协议**：`oss://`、`cosn://`、`gs://`、`abfs://`、`abfss://` 未引入对应 Hadoop FileSystem 依赖，配置时直接报 `ICEBERG_CONFIG_INVALID`。
- **不支持 Avro 数据文件**：数据文件只支持 Parquet 与 ORC；已有表的默认格式是 Avro 且未显式配置 `fileFormat` 时写前校验失败（`ICEBERG_CONFIG_INVALID`），不会自动退回 Parquet。删除文件不支持与数据文件不同的格式。
- **不包含表维护能力**：不负责小文件合并（Compaction）、快照过期（Expire Snapshots）、孤儿文件清理、以及将历史 Equality Delete 转换为 V3 Deletion Vector。
- **不支持无主键表与非主键分区 Upsert**：所有写入表必须有主键；V2/V3 分区表的分区来源列必须全部包含在主键中（不做跨分区双删补偿）。
- **不支持高阶/预览特性**：不支持 Format Version 4+、Branch / Tag 写入、V3 Row Lineage、`VARIANT` / `GEOMETRY` / `GEOGRAPHY` 列类型、V2/V3 提交前按主键预聚合。

---

## 使用者注意事项（预期管理）

1. **必须配合外部表维护任务**：V2/V3 增量采用 merge-on-read Equality Delete，长期同步后需通过 Spark / Flink / Apache Amoro 定期执行小文件合并与快照过期，否则下游读性能会随删除文件累积而下降。
2. **明确一致性边界**：V2/V3 提供端到端 Exactly-Once；V1 受限追加写及异构源位点无全序，承诺 **At-Least-Once**（不透明源位点会输出 `iceberg_replay_filter_bypassed` 告警并放行），下游读取请使用 `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY _tapdata_op_ts DESC)` 去重。
3. **确保源端提供完整 `before` 镜像**：若业务允许修改主键，请务必开启源端完整前镜像（如 MySQL `binlog_row_image=FULL`），否则无法删除旧主键值对应行。
4. **单写者与 S3 Path-Style 约束**：在 S3 上使用 `HadoopCatalog` 仅支持单写者，多写者场景请切换到 `HiveCatalog`；`pathStyleAccess` 默认为 `true`（适配 MinIO），连接标准 AWS S3 虚拟主机域名时请设为 `false`。
5. **严格写前校验与粘性失败**：源端与已有目标表存在不兼容类型（如 `VARCHAR -> INT`）或遇到字段级 DDL 时，任务会主动失败并拒绝后续写入，需人工确认表结构变更后重启。
6. **文件格式的行为变化**：自支持 ORC 起，未配置 `fileFormat` 时连接器跟随已有表的 `write.format.default`；此前连接器一律写 Parquet，已有的 ORC 表里曾被写入 Parquet 文件。首次写入加载或建表时锁定格式，重新建表或重启后重新解析。压缩设置覆盖数据文件与删除文件的同类表属性。显式配置与表格式不一致时按配置写，并输出 `iceberg_file_format_mismatch` 告警。
7. **生产上线前需在目标集群补做外部联调**：本地已验证全部单元测试在 Parquet 与 ORC 两种格式下各跑一遍、Parquet/Puffin DV 写读回与崩溃恢复逻辑；若使用真实 MinIO、Hive Metastore 锁或非 UTC 时区下的 MySQL `DATETIME`，建议先在测试环境执行对应集成验收后再上线。

---

## 本地构建与测试

模块要求 **JDK 17+**（如本机默认 JDK 低于 17，请显式指定 `JAVA_HOME`）：

单元测试会用 **Parquet 和 ORC 两种文件格式各跑一遍**：测试夹具按系统属性 `tapdata.iceberg.test.fileFormat` 建表，`pom.xml` 里 surefire 的第二个执行 `orc-test` 负责第二轮，报告在 `target/surefire-orc-reports/`。ORC 专属的用例在 `OrcCompressionTest`、`DataFileFormatTest`、`TableResolverFileFormatTest`、`FileTypeEdgeValueRoundTripTest`。

```bash
# 运行全部单元测试 + Phase 7 集成测试 + 打包 shaded uber-jar
JAVA_HOME=/path/to/jdk-17 mvn -B -pl connectors/iceberg-connector \
  clean test failsafe:integration-test failsafe:verify package \
  -DskipITs=false

# RustFS 对象存储冒烟测试（本机需有 Docker）
JAVA_HOME=/path/to/jdk-17 mvn -B -pl connectors/iceberg-connector \
  test-compile failsafe:integration-test failsafe:verify -DskipITs=false -Dit.test=RustfsSmokeIT
```

`RustfsSmokeIT` 用 Testcontainers 启动 RustFS，依次使用两个端点和同名桶，分别对 Parquet 和 ORC 验证全量写入、V2 跨提交等值删除与同批位置删除，并读回比对。没有 Docker、或配置的镜像仓库都拉不到镜像时，它按格式报告跳过。镜像默认依次从 Docker Hub、`docker.m.daocloud.io`、`docker.1ms.run` 拉取（均按摘要固定）；要优先走公司内网仓库，设置环境变量 `ICEBERG_IT_DOCKER_REGISTRIES=nexus.example.com/docker-proxy,docker.io`。**跳过不等于验证通过**，以 CI 报告里该测试显示通过为准。

```bash
# 连接外部 MinIO / Hive Metastore 执行全量集成测试（需按 IT 类配置环境变量）
JAVA_HOME=/path/to/jdk-17 mvn -B -pl connectors/iceberg-connector \
  verify -DskipITs=false
```
