# Implementation Plan: Iceberg 目标端连接器（格式版本 1 / 2 / 3 写入）

**Branch**: `feature/iceberg-connector-spec` | **Date**: 2026-12-11 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `/specs/001-iceberg-connector/spec.md`

## Summary

在 `connectors/iceberg-connector` 新增一个 Tapdata 目标端连接器，把初始同步数据与 CDC 事件写入 Iceberg 表。目标表为格式版本 1 时追加写并打操作类型标记；为版本 2、3 时在增量阶段按主键更新（equality delete）。数据文件与元数据由 `iceberg-core` 1.12.0 生成，连接器只实现提交编排：微批触发 → 关闭写入器 → `newAppend()` / `newRowDelta()` 提交 → 成功后按序确认位点。目录支持 Hadoop Catalog（含对象存储）与 Hive Catalog，通过 `CatalogProvider` 抽象可扩展。

架构、接口与源码引用全部来自 Spec 的"设计契约（附录）"（§2–§22），本计划不重新做技术选型。

## Technical Context

**Language/Version**: Java 17（`iceberg-core:1.12.0` 的 class 文件主版本为 61）

**Primary Dependencies**:
`org.apache.iceberg:iceberg-core:1.12.0`、`iceberg-data:1.12.0`、`iceberg-parquet:1.12.0`、`iceberg-hive-metastore:1.12.0`；`org.apache.hadoop:hadoop-common`、`hadoop-hdfs-client`、`hadoop-aws`（版本见 research.md R-1）；`io.tapdata:tapdata-pdk-api`（provided）。不引入任何 `org.apache.iceberg.flink` 构件。

**Storage**: Iceberg 表；仓库位于本地文件系统、HDFS 或 S3 兼容对象存储；元数据目录为 Hadoop Catalog 或 Hive Metastore。连接器状态保存在引擎的 `stateMap`。

**Testing**: JUnit 5 + Mockito（与 `paimon-plus-connector` 一致）。单元测试用 `iceberg-core` 自带的 `InMemoryCatalog` 与本地临时目录；集成测试用 MinIO 与本地 Hive Metastore。

**Target Platform**: Tapdata 引擎进程内，JDK 17 及以上。

**Project Type**: 引擎连接器模块（Maven 子模块，shade 成带依赖的 jar）

**Performance Goals**: 初始同步 100 万行可完成；增量提交默认 5000 条或 10 秒触发。吞吐目标待压测后确定（Spec O-4）。

**Constraints**: 提交成功之前不得确认位点；`commit()` 的结果未知时不得自行重试；每次 Iceberg 提交对应一个微批，不合并多个微批；Java 17 是硬性要求。

**Scale/Scope**: 单进程、每表一把锁、每表一个写入器；7 个用户故事；26 条功能需求。

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

`.specify/memory/constitution.md` 仍是未填写的模板，没有任何项目原则可检查。本门禁按"无适用原则"通过；项目建立原则后需要回头复查。

## Project Structure

### Documentation (this feature)

```text
specs/001-iceberg-connector/
├── plan.md              # 本文件
├── research.md          # 技术决策与依据
├── data-model.md        # 实体、状态键、快照摘要键
├── quickstart.md        # 验证与运行指南
├── contracts/           # 对外契约
│   ├── connector-config.md     # spec.json 配置项
│   ├── engine-capabilities.md  # 引擎能力注册与事件处理
│   ├── error-codes.md          # 错误码与日志事件
├── checklists/requirements.md
└── tasks.md             # 由 /speckit-tasks 生成
```

### Source Code (repository root)

```text
connectors/iceberg-connector/
├── pom.xml                                   # java.version=17，shade 打包
├── src/main/resources/
│   ├── spec.json                             # 连接器配置定义
│   └── docs/iceberg_en_US.md, iceberg_zh_CN.md
└── src/main/java/io/tapdata/connector/iceberg/
    ├── IcebergConnector.java
    ├── config/       IcebergConfig, IcebergWriteOptions, TableSettings
    ├── catalog/      CatalogProvider, CatalogProviderFactory, CatalogConfig,
    │                 CatalogHandle, HadoopCatalogProvider, HiveCatalogProvider
    ├── table/        TableResolver, TableHandle
    ├── schema/       TapTypeMapper, TapSchemaMapper, OperationMarkerColumn
    ├── record/       RowMapper
    ├── write/        WriteStrategy, WriteStrategyFactory, WriteEnvelope, Op,
    │                 AppendOnlyStrategy, EqualityDeltaStrategy,
    │                 RecordAppendTaskWriter, RecordDeltaTaskWriter
    ├── commit/       CommitCoordinator, CommitPlanner, TableCommitter,
    │                 CommitUnit, CommitOutcome, CommitStatus,
    │                 CommitStateStore, MicroBatchCoordinator, OffsetReplayFilter
    ├── service/      IcebergService, StopController
    └── exception/    IcebergErrorCode, IcebergConnectorException
connectors/pom.xml                           # 注册 <module>iceberg-connector</module>
src/test/java/io/tapdata/connector/iceberg/  # 单元测试，包路径与 main 对应
src/it/java/                                  # 集成测试（MinIO、Hive Metastore）
```

**Structure Decision**: 单个 Maven 子模块，放在 `connectors/iceberg-connector`，与 `paimon-plus-connector` 平级并沿用它的打包方式。包结构按依赖方向自上而下分层（Spec 附录 §4.2）：`service → commit / write / schema / catalog / config → exception`。`write` 与 `commit` 之间只通过 `WriteResult` 和 `CommitUnit` 耦合。

## Complexity Tracking

宪法门禁没有违规项，本表为空。以下两处是有意增加的复杂度，记录其理由：

| 设计点 | 为什么需要 | 被否决的更简单做法 |
| --- | --- | --- |
| 提交层拆成 `CommitPlanner` 与 `TableCommitter` | 计划（组织表操作）与执行（调用 `commit()`、映射异常）分开，前者可脱离真实 Catalog 做单元测试 | 一个大类同时负责两者 |
| V1 重放过滤 `OffsetReplayFilter` | 追加写不幂等，没有它重启后会重复 | 接受重复行 |
