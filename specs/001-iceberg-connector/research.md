# Research: Iceberg 目标端连接器

**Date**: 2026-12-11

所有结论都已对照 Iceberg 1.12.0 的 jar（`javap`）、源码标签 `apache-iceberg-1.12.0` 或本仓库代码核实。行号见 Spec 附录 §22。

## R-1 依赖与版本

**Decision**: 依赖 `iceberg-core`、`iceberg-data`、`iceberg-parquet`、`iceberg-hive-metastore`，版本统一 1.12.0；Hadoop 构件（`hadoop-common`、`hadoop-hdfs-client`、`hadoop-aws`）随 Iceberg 的传递依赖引入。不引入 `iceberg-flink*`。

**Rationale**: 连接器只用 `iceberg-core` 的公开类写文件与提交（Spec 附录 §4.1）。Flink 模块里需要移植的三个类（`BaseDeltaTaskWriter`、`UnpartitionedDeltaWriter`、`PartitionedDeltaWriter`）和 `IcebergFilesCommitter` 都是 package-private 或 Flink 算子，不能作为依赖使用。

**Alternatives considered**:
- 直接依赖 `iceberg-flink-runtime` 并在引擎里起 Flink mini-cluster：被否决，违背"运行在 Tapdata 引擎里、不依赖 Flink"的要求。
- 只依赖 `iceberg-core`、不要 `iceberg-data`：被否决，`GenericFileWriterFactory`（`GenericRecord` 的文件写入器工厂）在 `iceberg-data` 模块。

**已验证（T002，2026-12-13）**:
- `mvn -pl connectors/iceberg-connector -am -DskipTests package`（JDK 17）与 `dependency:tree` 均通过。
- 实际依赖版本：Iceberg 1.12.0、Parquet 1.17.1、Hadoop 3.4.3（`hadoop-common` / `hadoop-hdfs-client` / `hadoop-aws`）、Hive Metastore 2.3.10。
- `hive-metastore:2.3.10` 在 POM 中需排除 `jdk.tools:jdk.tools`（JDK 17 无 `tools.jar`）、`parquet-hadoop-bundle:1.8.1`（避免遮蔽 Parquet 1.17.1）、`hive-shims-0.23`（避免拉入 Hadoop 2.7.2 YARN）及 `hbase-*`/`orc-core`/`derby`/`jetty-all`。
- `ServicesResourceTransformer` 已正确合并 `META-INF/services/org.apache.hadoop.fs.FileSystem`（包含 Local/HDFS/WebHDFS；`S3AFileSystem` 通过 `fs.s3a.impl` 加载；Iceberg 1.12.0 的 `FileIO` 通过 `CatalogUtil.loadFileIO` 反射加载而非 `ServiceLoader`）。
- 与 `paimon-plus-connector`（Hadoop 3.3.6）为各自独立 shade 的连接器 jar，运行期由引擎连接器类加载器隔离（实机双连接器同进程验证随端到端验收覆盖）。

## R-2 Java 版本

**Decision**: 模块以 Java 17 编译（在模块 `pom.xml` 里设 `<java.version>17</java.version>`）。

**Rationale**: `iceberg-core:1.12.0` 的 class 主版本是 61（Java 17）；引擎 API `tapdata-pdk-api:2.0.11` 也是 Java 17；仓库里 `kafka-enhanced-connector`、`kafka-avro-connector`、`postgres-connector` 已有同样做法。

**Alternatives considered**: 改用 Iceberg 1.9.x（仍支持 Java 8/11）：被否决，用户明确要求最新版本，且旧版本写不了格式版本 3。

## R-3 行类型与写入器

**Decision**: 运行期行实例用 `org.apache.iceberg.data.GenericRecord`；写入器泛型参数统一用 `org.apache.iceberg.data.Record`（与 `GenericFileWriterFactory` 实现的 `FileWriterFactory<Record>` 匹配）；文件写入器工厂用公开构造器 `new GenericFileWriterFactory.Builder(table)`（`builderFor` 为 package-private，不可调用）。纯追加用 `UnpartitionedWriter<Record>` 或继承 `PartitionedFanoutWriter<Record>`；带删除的写入器继承 `BaseTaskWriter<Record>` 并使用其内部类 `BaseEqualityDeltaWriter`。凡需传给 `PartitionKey.partition(...)` 或 `BaseEqualityDeltaWriter.asStructLike` / `asStructLikeKey` 的 `Record`，必须通过 `org.apache.iceberg.data.InternalRecordWrapper` 转为 Iceberg 内部表示（将 `LocalDate`/`LocalTime`/`LocalDateTime`/`OffsetDateTime`/`byte[]` 转为内部类型）。分区 delta 写入器按 `new PartitionKey(spec, deleteSchema)` 路由，确保仅含主键列的 `DELETE` 也能正确路由。

**Rationale**: `Record`、`BaseTaskWriter<T>`、`UnpartitionedWriter<T>`、`PartitionedFanoutWriter<T>`、`InternalRecordWrapper` 与 `GenericFileWriterFactory.Builder` 都是公开 API。Flink 的 `RowDataTaskWriterFactory` 就是这个结构，只是行类型用 `RowData` + `RowDataWrapper`；换成 `Record` + `InternalRecordWrapper` 后结构原样成立，且避免了 Java 泛型不变性编译错误与日期时间列的 `ClassCastException`。

**Alternatives considered**:
- 用 `GenericAppenderBuilder` + `FileAppender` 再手写分区路由与 equality delete 文件：被否决，等于重写 `BaseTaskWriter` 已有的滚动、分区、同提交内去重逻辑。
- 直接将 `GenericRecord` 作为 `StructLike` 传给 `PartitionKey` 和 `StructLikeMap`：被否决，时间/日期/定长字节类型在运行时会抛 `ClassCastException`。

## R-4 删除方式

**Decision**: 版本 2、3 在增量阶段跨提交统一使用 equality delete，不读取或修改表的行级操作属性；同一提交内同主键去重产生的位置删除在 V2 表走位置删除文件（`useDv = false`），在 V3 表按 Iceberg 1.12.0 规范走 Puffin deletion vector（`useDv = true`，否则 `MergingSnapshotProducer` 拒绝 V3 写 Parquet 位置删除文件）。

**Rationale**: deletion vector 是位置删除，流式写入要重写文件才能生成。Flink 的流式 upsert 也只写 equality delete（`RowDataTaskWriterFactory.create()` 给 delta 写入器的 `dvFileWriter` 传 `null`）。同一提交内同主键的去重由 `BaseEqualityDeltaWriter.write()` 用位置删除完成。

**Alternatives considered**: 每次更新都重写受影响的数据文件以生成 deletion vector：被否决，写放大不可接受。

## R-5 提交编排

**Decision**: 一个微批对应一次 Iceberg 提交。无删除文件用 `table.newAppend()`，有则用 `table.newRowDelta()`；两种情况都不调用 `validate*`。摘要属性写入 `tapdata.job-id` 与 `tapdata.commit-seq`。乐观并发重试交给 `SnapshotProducer.commit()`。

**Rationale**: 与 `IcebergFilesCommitter.commitDeltaTxn()` 一致。不做行级校验的理由是 equality delete 只作用于更早序号的数据，重试只会把删除推后。

**Alternatives considered**: 合并多个微批为一次提交以减少快照数：被否决，会让后一批的删除错误地作用于前一批的数据（Flink committer 注释中说明的问题）。

## R-6 Exactly-Once 在引擎里的形态

**Decision**: 先提交、后确认位点。位点确认只通过 `TapConnectionContext.getFlushOffsetCallback()`，按事件顺序逐个调用。重启恢复分两种：版本 2、3 靠 upsert 幂等；版本 1 靠 `OffsetReplayFilter` 丢弃已提交位点之前的事件。

**Rationale**: 引擎没有检查点回调；可持久化的状态只有 `stateMap`（`KVMap<Object>`）。`PaimonService.executeCallbacks` 就是"提交成功后按保留顺序回调"的现成做法。

**Alternatives considered**: 依赖引擎在检查点时通知连接器：不存在这个接口。

**已验证（T051–T053，2026-12-13，对照 `../tapdata` 引擎源码 + 本仓库源连接器 + Maven Failsafe IT）**:
- **前提 1（同一 `sourceLane` 内 `streamOffset` 可比较先后）——不普遍成立**：
  - 源码证据：`../tapdata/iengine/iengine-app/src/main/java/io/tapdata/flow/engine/V2/node/hazelcast/data/pdk/HazelcastTargetPdkBaseNode.java:1555-1566` 原样透传源连接器的 `Object streamOffset`，引擎不附加全局递增序号，也不要求实现 `Comparable`。
  - 主流源连接器位点类型均未实现 `Comparable` 且无统一全序：`MysqlStreamOffset`（`Map<String, String>` 含 `file`/`pos`/`gtids`）、`PostgresOffset`（POJO）、`MongoV4StreamOffset`（不透明 BSON `resumeToken`）、`ShareCDCOffset`（多键 `sequenceMap` + 原始 `streamOffset`）。
  - Failsafe 实测（`OffsetComparabilityIT`，2/2 通过）：纯标量数字位点可比较，但对 MySQL binlog `Map` 做通用字符串比较会把更新的 `pos=100` 误判为小于 `pos=9`，若盲目过滤会导致静默丢数据。
- **前提 2（`stateMap` 写入在进程崩溃后可见）——仅在默认持久化外置存储且 `writeDelaySeconds == 0` 时成立**：
  - 源码证据：`../tapdata/iengine/iengine-common/src/main/java/io/tapdata/flow/engine/V2/entity/PdkStateMap.java:70-88,249-250` 经 `ConstructIMap` 写 Hazelcast `IMap`，`ExternalStorageUtil.java:56,140` 默认 `DEFAULT_WRITE_DELAY_SECONDS = 0`，`PersistenceStorage.java:139-144` 将 `MapStoreConfig.setWriteDelaySeconds(0)` 配为同步 write-through（直写 MongoDB / RocksDB / HttpTM）。
  - 风险边界：`PdkStateMap` 未强制覆盖 `writeDelaySeconds`，若运维将默认 `ExternalStorage` 配为 `memory` 或 `writeDelaySeconds > 0`（write-behind），`SIGKILL` 时内存态会丢失。
  - Failsafe 实测（`StateDurabilityIT`，1/1 通过，真实子 JVM `SIGKILL`）：write-through 下 `commitUser`/`nextSeq`/`pending`/`lane.offset` 全部存活；write-behind / `memory` 下全部丢失。
- **影响与最终决策（T054 已由用户确认，2026-12-13）**：版本 2、3 不依赖 `OffsetReplayFilter`，仍完整满足 Exactly-Once；用户已确认版本 1 增量降级为**至少一次（At-Least-Once）**——仅对精确相等的已提交位点或严格可比较的纯整数标量位点执行过滤，对 MySQL/PostgreSQL/MongoDB 等不透明源位点输出 `iceberg_replay_filter_bypassed` 告警并放行（绝不误丢数据），下游按 `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY _tapdata_op_ts DESC)` 合并仍天然幂等。Spec FR-016 的 O-2 待澄清标记已关闭。

## R-7 版本 1 的标记列与排序辅助列

**Decision**: 标记列 `_tapdata_op`（string，可选 `required = false`，取值 `I`/`U`/`D`）必须存在，不可关闭。排序辅助列 `_tapdata_op_ts`（long，可选 `required = false`）默认开启，编码为 `(commitSeq << 24) | (rowIndex & 0xFFFFFFL)`（跨微批、跨重启严格单调递增，单微批行数上限 `1 << 24`），可改名或设为空串关闭。

**Rationale**: 没有顺序信息时下游无法判断同一主键的两行哪行更新；仅在微批内递增会导致跨批/重启倒退，利用已按 R2 恢复的 `commitSeq` 作为高位即可免额外状态保证全局单调。默认开启是按用户未回复的待确认事项（Spec O-1）所做的取定。

## R-8 目录

**Decision**: `CatalogProvider` 接口 + 两个实现（Hadoop、Hive）。由于 `CachingCatalog` 在 Iceberg 1.12.0 中既未实现 `SupportsNamespaces` 也未实现 `Closeable`，`CatalogProvider.create` 返回 `CatalogHandle`，分别持有 `CachingCatalog.wrap(raw)`（用于表操作）、底层原始 Catalog 的 `SupportsNamespaces`（用于建库/枚举库）以及底层 `Closeable`（用于 `onStop` 释放资源，防止 Hive Metastore 连接泄漏）。连接器内部只面向 `CatalogHandle`（底层即 `Catalog` 与 `SupportsNamespaces`）。

**Rationale**: 用户要求第一版做 Hadoop（含对象存储）与 Hive，并在设计上兼容其他 Catalog。`iceberg-core` 自带 `HadoopCatalog`、`RESTCatalog`、`JdbcCatalog`，`iceberg-hive-metastore` 提供 `HiveCatalog`。直接把 `CachingCatalog` 强转为 `SupportsNamespaces` 或 `Closeable` 会导致 `ClassCastException` 或资源泄漏。

**已知限制**: Iceberg `HadoopCatalog` 依赖底层文件系统的原子 rename；在 S3/OSS/COS 等对象存储上仅支持单写者（单同步任务写同一张表），多写者并发需使用 `HiveCatalog`（或后续 REST/JDBC/Glue Catalog）。

## R-9 打包

**Decision**: 沿用 `paimon-plus-connector` 的 shade 配置：`ServicesResourceTransformer` + `ManifestResourceTransformer`，排除 log4j、slf4j 的绑定实现。

**Rationale**: Iceberg 的 `FileIO` 通过 `java.util.ServiceLoader` 发现，shade 时必须合并 `META-INF/services`；日志绑定由引擎统一提供。

## R-10 测试策略

**Decision**: 单元测试用 `InMemoryCatalog` + 临时目录，不依赖集群；集成测试用 MinIO 与本地 Hive Metastore；端到端验收在引擎内执行 Spec 附录 §17.1 的 A1–A10。

**Rationale**: `InMemoryCatalog` 在 `iceberg-core` 里，可直接用于测试提交编排与写入策略。故障注入（提交后回调前杀进程、提交中断网）只能在集成或端到端层做。
