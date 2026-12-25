---
description: "Iceberg 目标端连接器的实现任务清单"
---

# Tasks: Iceberg 目标端连接器（格式版本 1 / 2 / 3 写入）

**Input**: Design documents from `/specs/001-iceberg-connector/`

**Prerequisites**: [plan.md](plan.md)（必需）、[spec.md](spec.md)（用户故事）、[research.md](research.md)、[data-model.md](data-model.md)、[contracts/](contracts/)

**Tests**: 包含测试任务。Spec 附录 §17.2 明确规定了单元测试与集成测试两个分层，所以每个用户故事先写测试，再写实现。

**Organization**: 任务按用户故事分组，每个故事可以独立实现和验证。

## Format: `[ID] [P?] [Story] Description`

- **[P]**: 可并行（不同文件，不依赖未完成的任务）
- **[Story]**: 所属用户故事（US1–US8）
- 描述里给出确切文件路径

## Path Conventions

模块根目录：`connectors/iceberg-connector/`。下文用 `M/` 代指 `connectors/iceberg-connector/src/main/java/io/tapdata/connector/iceberg/`，`T/` 代指 `connectors/iceberg-connector/src/test/java/io/tapdata/connector/iceberg/`。

## 两个未决的默认取定

用户没有回答 Spec 中的两个待澄清问题，本清单按以下取定编排，实现时如结论变化需要回头调整对应任务：

- **Spec O-1（FR-006）**：版本 1 表默认带排序辅助列 `_tapdata_op_ts`（编码 `(commitSeq << 24) | (rowIndex & 0xFFFFFFL)`，跨微批跨重启严格单调递增），可改名或设为空串关闭。对应 T026、T039。
- **Spec O-2（FR-016）**：版本 1 的重放过滤先验证前提，再实现。对应 T051–T056。

---

## Phase 1: Setup（模块初始化）

**Purpose**: 建立可构建的模块骨架，并确认依赖与打包可行

- [X] T001 在 `connectors/iceberg-connector/pom.xml` 创建模块：`<java.version>17</java.version>`，依赖 `iceberg-core`、`iceberg-data`、`iceberg-parquet`、`iceberg-hive-metastore`（统一 1.12.0）、`tapdata-pdk-api`（provided，继承父 POM 版本），shade 插件带 `ServicesResourceTransformer` 与 `ManifestResourceTransformer` 并排除 log4j、slf4j 绑定（打包规则见 `research.md` R-9）；在 `connectors/pom.xml` 注册 `<module>iceberg-connector</module>`
- [X] T002 验证依赖与打包：运行 `mvn -pl connectors/iceberg-connector -am -DskipTests package` 与 `dependency:tree`，确认产物 `META-INF/services/org.apache.iceberg.io.FileIO` 存在、Hadoop 构件版本与引擎不冲突；把 Hadoop 版本和类加载隔离结论追加到 `specs/001-iceberg-connector/research.md` 的 R-1
- [X] T003 [P] 在 `connectors/iceberg-connector/src/main/resources/spec.json` 定义连接级、节点级、表级配置项，并在 `configOptions.capabilities` 中声明 `{ "id": "flush_offset_callback" }`；键名、类型、默认值与 `contracts/connector-config.md` 一致
- [X] T004 [P] 创建入口类 `M/IcebergConnector.java`：`@TapConnectorClass("spec.json")`，继承 `ConnectorBase`，按 `contracts/engine-capabilities.md` 注册能力（含 `supportCreateIndex` 空操作忽略、以及 `supportNewFieldFunction` / `supportDropFieldFunction` / `supportAlterFieldNameFunction` / `supportAlterFieldAttributesFunction` 字段 DDL 显式拦截），codec 注册不盲目将结构化 `TapArrayValue`/`TapMapValue` 压平为 JSON 字符串；方法体先转交给 `M/service/IcebergService.java`（本任务只建空壳）

**Checkpoint**: 模块可以单独构建出 jar，配置定义与入口骨架就位

---

## Phase 2: Foundational（阻塞性前置）

**Purpose**: 所有用户故事都要用到的类型映射、目录、状态、微批、提交骨架

**⚠️ CRITICAL**: 本阶段完成之前不能开始任何用户故事

- [X] T005 [P] 在 `M/exception/IcebergErrorCode.java` 定义 `contracts/error-codes.md` 列出的全部错误码常量
- [X] T006 [P] 在 `M/exception/IcebergConnectorException.java` 实现带错误码的异常（可携带原始异常，消息构造对密钥脱敏）
- [X] T007 [P] 在 `M/config/IcebergConfig.java`、`M/config/IcebergWriteOptions.java`、`M/config/TableSettings.java` 实现配置读取与校验：必填项非空（如 `catalogType=hive` 时 `hiveMetastoreUris` 必填）、数值项为正整数且 `microBatchMaxRecords <= 1 << 24`、枚举项只接受契约取值、V1 标记列与排序列非冲突，非法值抛 `ICEBERG_CONFIG_INVALID` / `ICEBERG_CATALOG_TYPE_UNSUPPORTED` / `ICEBERG_OPERATION_FIELD_CONFLICT`
- [X] T008 [P] 写测试 `T/schema/TapTypeMapperTest.java`：按 `data-model.md` 与 Spec 附录 §13 的映射表逐类型断言（含整数溢出/Decimal 超 38 位/TIME 超出 `[00:00:00, 24:00:00)` → `ICEBERG_VALUE_OUT_OF_RANGE`；新建表时间戳降微秒、已有 V3 `TimestampNanoType` 保留纳秒；主键列标为 `required`、浮点或复合类型主键 → `ICEBERG_PRIMARY_KEY_INVALID`）
- [X] T009 [P] 实现 `M/schema/TapTypeMapper.java`（Tap 类型 → Iceberg `Type`）与 `M/schema/TapSchemaMapper.java`（`TapTable` → `Schema`，主键列标为 `required`、非主键列 `optional`，校验主键为非浮点基本类型，维护列 ID 与 `identifier-field-ids`），让 T008 通过
- [X] T010 [P] 实现 `M/catalog/CatalogHandle.java`（封装 `CachingCatalog.wrap(raw)` + 底层 `SupportsNamespaces` + 底层 `Closeable`，避免 `CachingCatalog` 强转失败与连接泄漏）、`M/catalog/CatalogProvider.java`、`M/catalog/CatalogProviderFactory.java`、`M/catalog/CatalogConfig.java` 与 `M/catalog/HadoopCatalogProvider.java`（未知 `catalogType` 抛 `ICEBERG_CATALOG_TYPE_UNSUPPORTED`）
- [X] T011 写测试 `T/catalog/CatalogProviderFactoryTest.java`：Hadoop 类型可创建 `CatalogHandle`、经 `namespaces()` 建库、经 `close()` 正常关闭无 `ClassCastException`；未知类型被拒绝；连接不可达时报 `ICEBERG_CATALOG_UNAVAILABLE`
- [X] T012 实现 `M/table/TableHandle.java` 与 `M/table/TableResolver.java`：通过 `CatalogHandle` 执行 `load`、`create`、`drop`，以及 `formatVersion()`（`TableUtil.formatVersion`）；版本不是 1、2、3 时抛 `ICEBERG_FORMAT_VERSION_UNSUPPORTED`
- [X] T013 [P] 写测试 `T/commit/CommitStateStoreTest.java`：`putIfAbsent` 取提交者 ID、`nextSeq` 不得倒退、提交者 ID 变化即失败、写后读回核对、`version` 不匹配抛 `ICEBERG_STATE_CORRUPTED`、`pending` 文件清单读写与清除（键名与约束见 `data-model.md` 的"连接器状态"）
- [X] T014 [P] 实现 `M/commit/CommitStateStore.java`（含 `pendingFiles` / `savePending` / `clearPending`），让 T013 通过
- [X] T015 [P] 写测试 `T/commit/MicroBatchCoordinatorTest.java`：按条数触发、按时间触发、两者都不满足不触发；多表共享同一 `sourceLane` 时必须所有前置表均已提交才释放回调；心跳控制事件在存在未提交表数据时排入等待队列、无未提交数据时立即释放
- [X] T016 [P] 实现 `M/commit/MicroBatchCoordinator.java`（按 `sourceLane` 维护有序回调保留队列与多表世代栅栏，对齐 `PaimonMicroBatchCoordinator`），让 T015 通过
- [X] T017 实现 `M/record/RowMapper.java`：`toRecord`、`toKeyRecord`（返回 `Record` / `GenericRecord`）；支持 V2/V3 `DELETE` 仅凭含主键列的 before 镜像构造 `key`（`row` 可为 null）、V1 `DELETE` 要求完整 before 镜像；检测携带 before 镜像且主键值变更的 `UPDATE` 供上层拆分；镜像缺失抛 `ICEBERG_IMAGE_MISSING`，主键值为空抛 `ICEBERG_PRIMARY_KEY_INVALID`
- [X] T018 实现 `M/service/IcebergService.java` 骨架：每表一把锁、`writeRecord` 的批次准入六项检查（含 `nodeIds`、`streamOffset`、`Long sourceTime`、`flushOffsetCallback`、`TypeUtil.validateWriteSchema`，见 `contracts/engine-capabilities.md`）、粘性失败、释放锁后按序执行位点回调、`afterInitialSync` 与 `processControl`（含 CDC 心跳校验与 `INITIAL_SYNC` 心跳忽略）入口
- [X] T019 写测试 `T/commit/CommitPlannerTest.java`：无删除文件 → `newAppend()` 且逐个 `appendFile`；有 → `newRowDelta()` 且 `addRows`/`addDeletes`；不调用任何 `validate*`；摘要属性 `tapdata.job-id`、`tapdata.commit-seq`、`tapdata.source-offset`
- [X] T020 实现 `M/commit/CommitPlanner.java`、`M/commit/CommitUnit.java`、`M/commit/CommitOutcome.java`、`M/commit/CommitStatus.java`、`M/commit/TableCommitter.java`、`M/commit/CommitCoordinator.java`（提交前 `savePending`，`COMMITTED` 时 `markCommitted` 并清 `pending`，`FAILED` 时删文件并清 `pending`，`OUTCOME_UNKNOWN` 保留 `pending`），让 T019 通过；异常映射按 `contracts/error-codes.md`（含 `RuntimeIOException` → `FAILED`）

**Checkpoint**: 类型映射、目录、状态、微批、提交计划都可用且有测试覆盖；此时还没有任何写入实现

---

## Phase 3: User Story 1 - 初始同步到任意格式版本的表 (Priority: P1) 🎯 MVP

**Goal**: 存量数据能完整写入版本 1、2、3 的目标表

**Independent Test**: 用 `InMemoryCatalog` 建三张表，各写入 1000 行初始同步事件，读回行数为 1000；版本 1 每行标记为 `I`；版本 2、3 没有删除文件；表的格式版本、分区、属性未变（`quickstart.md` 故事 1）

### Tests for User Story 1 ⚠️

- [X] T021 [P] [US1] 写测试 `T/write/RecordAppendTaskWriterTest.java`：无分区与有分区（含 date/timestamp 分区列，验证 `InternalRecordWrapper` 不抛 `ClassCastException`）两种表各写入若干行，`complete()` 返回的 data 文件可读回且行数正确；`abort()` 删除已写出的文件
- [X] T022 [P] [US1] 写测试 `T/service/InitialSyncTest.java`：三种格式版本各写入 1000 行并提交，读回行数一致；版本 1 带 `_tapdata_op = 'I'` 与递增 `_tapdata_op_ts`；已有表的结构、分区、属性、格式版本不变

### Implementation for User Story 1

- [X] T023 [US1] 在 `M/write/Op.java`、`M/write/WriteEnvelope.java`、`M/write/WriteStrategy.java` 定义写入方式接口与操作事件（行类型为 `org.apache.iceberg.data.Record`，约束见 `data-model.md`）
- [X] T024 [US1] 实现 `M/write/RecordAppendTaskWriter.java`：无分区用 `UnpartitionedWriter<Record>`，分区继承 `PartitionedFanoutWriter<Record>`（通过 `InternalRecordWrapper` 包装后计算 `PartitionKey`）；`fileWriterFactory` 用公开构造器 `new GenericFileWriterFactory.Builder(table)`（不调 package-private `builderFor`），不设 equality 参数；`outputFileFactory` 用 `OutputFileFactory.builderFor(table, 0, commitSeq).operationId(commitUser)`（参考 Spec 附录 §22.2–§22.3）
- [X] T025 [US1] 实现 `M/write/AppendOnlyStrategy.java` 与 `M/write/WriteStrategyFactory.java`：三种 `Op` 都追加一行；版本 1 时写标记列 `_tapdata_op`（`I`/`U`/`D`）及启用时的排序辅助列 `_tapdata_op_ts = (commitSeq << 24) | (rowIndex & 0xFFFFFFL)`
- [X] T026 [US1] 实现 `M/schema/OperationMarkerColumn.java`：建版本 1 新表时加可选标记列 `_tapdata_op`（及启用时的 `_tapdata_op_ts`）；已有表缺列时在单次 `updateSchema().addColumn(...).commit()` 中补齐；任一列与源字段同名或两列互相同名时抛 `ICEBERG_OPERATION_FIELD_CONFLICT`
- [X] T027 [US1] 在 `M/service/IcebergService.java` 接通初始同步路径：`acceptInitial` 计数 → 写入 → 按条数触发提交 → `afterInitialSync` 做最终提交；初始同步不确认位点
- [X] T028 [US1] 调整 `M/write/RecordAppendTaskWriter.java`、`M/write/AppendOnlyStrategy.java`、`M/service/IcebergService.java` 直到 T021、T022 通过

**Checkpoint**: 用户故事 1 可独立运行：初始同步到三种格式版本的表

---

## Phase 4: User Story 2 - 持续同步变更（版本 2 / 3，按主键更新） (Priority: P1)

**Goal**: 增量阶段的插入、更新、删除反映到目标表，每个主键最多一行

**Independent Test**: 对同一主键依次插入、更新、删除、再插入，分多次提交；另一主键在同一提交内插入后更新；另测携带 before 镜像的主键修改更新。读回每个主键恰好 0 或 1 行，值等于最后一条事件（`quickstart.md` 故事 2）

**Depends on**: Phase 3（提交路径与位点确认顺序）

### Tests for User Story 2 ⚠️

- [X] T029 [P] [US2] 写测试 `T/write/RecordDeltaTaskWriterTest.java`：`INSERT`/`UPDATE` 产生 data 文件 + 仅含主键列的删除文件；`DELETE`（仅含主键列、无非主键列）只产生删除文件且在 date/timestamp 分区表上正确路由；同提交内同主键两次写入读回只有一行
- [X] T030 [P] [US2] 写测试 `T/service/CdcUpsertTest.java`：多次提交的插入、更新、删除、删除后再插入、以及携带 before 镜像修改主键值的更新序列，读回结果与源表一致；多表共享同一 `sourceLane` 时位点回调严格按栅栏顺序触发

### Implementation for User Story 2

- [X] T031 [US2] 实现 `M/write/RecordDeltaTaskWriter.java`：继承 `BaseTaskWriter<Record>`（`useDv = formatVersion >= 3`，满足 Iceberg 1.12.0 V3 位置删除要求），持有 `schema` 与 `deleteSchema` 两个 `InternalRecordWrapper`，内部 `RecordDeltaWriter extends BaseEqualityDeltaWriter` 实现 `asStructLike` 与 `asStructLikeKey`；无分区单个写入器，分区按 `new PartitionKey(spec, deleteSchema)` + `keyWrapper` 路由（移植 Spec 附录 §22.2 的 `BaseDeltaTaskWriter`、`UnpartitionedDeltaWriter`、`PartitionedDeltaWriter`）
- [X] T032 [US2] 实现 `M/write/EqualityDeltaStrategy.java`：`INSERT`/`UPDATE` 先 `deleteKey` 再 `write`，`DELETE` 只 `deleteKey`；删除文件的行 schema 为主键列投影（`TypeUtil.select`），`new GenericFileWriterFactory.Builder(table)` 同时配置 `equalityFieldIds` 与 `equalityDeleteRowSchema`
- [X] T033 [US2] 在 `M/service/IcebergService.java` 增加前置校验：主键非空（`ICEBERG_PRIMARY_KEY_MISSING`）、主键列为非浮点基本类型（`ICEBERG_PRIMARY_KEY_INVALID`）、版本 2/3 分区表每个分区字段的来源列属于主键（`ICEBERG_PARTITION_UPSERT_UNSUPPORTED`，见 `data-model.md` 的 `TargetTable` 约束）
- [X] T034 [US2] 在 `M/service/IcebergService.java` 接通增量路径：`acceptCdc` & `reserveCdcOffset` → 携带 before 镜像修改主键的 `UPDATE` 拆为 `DELETE(oldKey)` + `INSERT(newRow, newKey)` → `EqualityDeltaStrategy` 写入 → 提交 → 释放锁后按 `MicroBatchCoordinator.markCommitted` 返回的顺序确认位点
- [X] T035 [US2] 调整 `M/write/RecordDeltaTaskWriter.java`、`M/write/EqualityDeltaStrategy.java`、`M/service/IcebergService.java` 直到 T029、T030 通过

**Checkpoint**: 版本 2、3 的表可以持续同步变更，每个主键最多一行

---

## Phase 5: User Story 3 - 持续同步变更（版本 1，追加写 + 操作标记） (Priority: P1)

**Goal**: 版本 1 的表以追加方式记录变更，带操作类型标记与跨批跨重启单调顺序信息

**Independent Test**: 写入插入、更新、删除各一条，读回三行，标记为 `I`、`U`、`D`，`_tapdata_op_ts` 跨微批与重启严格递增；按文档查询方式可还原源表（`quickstart.md` 故事 3）

**Depends on**: Phase 3、Phase 4（位点确认顺序与增量路径）

### Tests for User Story 3 ⚠️

- [X] T036 [P] [US3] 写测试 `T/service/V1CdcTest.java`：插入、更新、删除各一条，读回三行且标记与 `_tapdata_op_ts` 顺序正确；跨两次提交及重启后 `_tapdata_op_ts` 严格递增；携带 before 镜像修改主键值的更新拆为旧主键 `D` + 新主键 `I` 两行；已有表缺 `_tapdata_op` / `_tapdata_op_ts` 时被自动补上；1000 条不改主键事件读回新增 1000 行
- [X] T037 [P] [US3] 写测试 `T/commit/OffsetReplayFilterTest.java`：位点不大于已提交位点的事件被判为已提交；已提交位点按 `sourceLane` 隔离

### Implementation for User Story 3

- [X] T038 [US3] 扩展 `M/write/AppendOnlyStrategy.java`：增量阶段 `UPDATE` 追加 after 镜像并标记 `U`，`DELETE` 追加完整 before 镜像并标记 `D`；单微批行数达到 `1 << 24` 前强制切批防止 `_tapdata_op_ts` 低位溢出
- [X] T039 [US3] 扩展 `M/schema/OperationMarkerColumn.java`：按 `v1OperationOrderField` 维护可选 `_tapdata_op_ts`（`long`，`required = false`），空串表示关闭；与 `v1OperationField` 或源字段冲突抛 `ICEBERG_OPERATION_FIELD_CONFLICT`
- [X] T040 [US3] 实现 `M/commit/OffsetReplayFilter.java` 的判定逻辑骨架：`alreadyCommitted(sourceLane, offset)` 读 `CommitStateStore.committedOffset`（位点的比较方式在 **T051** 确定后填入）
- [X] T041 [US3] 在 `M/service/IcebergService.java` 接通版本 1 的增量路径：过滤命中时丢弃数据但保留位点进入 `sourceLane` 确认队列；携带 before 镜像修改主键的 `UPDATE` 拆为旧主键 `D` + 新主键 `I` 两行
- [X] T042 [US3] 调整 `M/write/AppendOnlyStrategy.java`、`M/commit/OffsetReplayFilter.java`、`M/service/IcebergService.java` 直到 T036、T037 通过

**Checkpoint**: 三种格式版本的表都能持续同步变更

---

## Phase 6: User Story 4 - 故障重启后不丢不重 (Priority: P1)

**Goal**: 崩溃、断网、强制停止后重启，目标表数据与从未中断一致

**Independent Test**: 在"已提交未确认位点"处中断后重建服务并重放；提交抛 `CommitStateUnknownException`；基于 `pending` 清单的残留文件清理（`quickstart.md` 故事 4）

**Depends on**: Phase 3–5

### Tests for User Story 4 ⚠️

- [X] T043 [P] [US4] 写测试 `T/commit/RecoveryTest.java`：起始序号取 `stateMap` 与表内本提交者最新快照 `tapdata.commit-seq + 1` 的较大者并写回 `stateMap`；`cleanupPending` 当 `pending.seq >= startingSeq` 时删除清单文件并清 `pending`，当 `pending.seq < startingSeq` 时保留已生效文件仅清 `pending`，且不删除其他提交者的文件
- [X] T044 [P] [US4] 写测试 `T/service/FaultRecoveryTest.java`：提交成功后回调抛异常，重建服务并重放，三种版本均无重复无丢失；`CommitStateUnknownException` 导致任务粘性失败、位点未确认、无重试且保留 `pending`
- [X] T045 [P] [US4] 写测试 `T/commit/CommitTimeoutTest.java`：等待超过 `commitTimeoutMs` 时结果为 `OUTCOME_UNKNOWN`，不重试、不删文件、保留 `pending`

### Implementation for User Story 4

- [X] T046 [US4] 实现 `M/commit/TableCommitter.java` 的 `recover()`：沿快照父链查找 `tapdata.job-id` 等于本提交者的最大 `tapdata.commit-seq`，返回 `max(seqFromState, maxCommittedSeq + 1)`（移植 Spec 附录 §22.1 的 `SinkUtil.getMaxCommittedCheckpointId` 第 83–104 行）
- [X] T047 [US4] 实现 `M/commit/TableCommitter.java` 的 `cleanupPending()`：按 `CommitStateStore` 中的 `pending` 清单判定，`pending.seq >= startingSeq` 时通过 `table.io().deleteFile(path)` 删除未生效文件（忽略不存在的文件）后清 `pending`；`pending.seq < startingSeq` 时保留文件仅清 `pending`（无需列举对象存储目录，见 FR-015）
- [X] T048 [US4] 在 `M/commit/CommitCoordinator.java` 增加提交等待上限（独立执行器 `Future.get(commitTimeoutMs, MILLISECONDS)`）：超时映射为 `OUTCOME_UNKNOWN`；`FAILED` 清理文件并清 `pending`，`OUTCOME_UNKNOWN` 不删文件保留 `pending`，两者都不推进 `nextSeq`、不确认位点
- [X] T049 [US4] 在 `M/service/IcebergService.java` 的启动流程中串起 R1–R4：读提交者 ID → `recover`（并同步 `nextSeq`）→ `cleanupPending` → 清空缓冲并重新加载表
- [X] T050 [US4] 调整 `M/commit/TableCommitter.java`、`M/commit/CommitCoordinator.java`、`M/service/IcebergService.java` 直到 T043、T044、T045 通过

**Checkpoint**: 四个 P1 用户故事全部可用；此时是最小可用产品

---

## Phase 7: 验证版本 1 重放过滤的前提（Spec O-2）

**Purpose**: 在真实引擎里确认两个前提，决定 FR-016 的最终形态

- [X] T051 在 `connectors/iceberg-connector/src/it/java/io/tapdata/connector/iceberg/OffsetComparabilityIT.java` 写验证用例：取引擎实际下发的 `TapCallbackOffset`，验证同一 `sourceLane` 内位点可以比较先后
- [X] T052 在 `connectors/iceberg-connector/src/it/java/io/tapdata/connector/iceberg/StateDurabilityIT.java` 写验证用例：写入 `stateMap` 后强制结束进程再重启，确认"已提交位点"、`pending` 与"下一个提交序号"仍可读
- [X] T053 运行 T051、T052，把结论写入 `specs/001-iceberg-connector/research.md` 的 R-6；两个前提都成立则关闭 Spec FR-016 的待澄清标记
- [X] T054 **（需用户决定，前提不成立时）** 向用户确认版本 1 是否接受降级为"至少一次"；根据回答更新 Spec FR-016 与 `contracts/error-codes.md`
- [X] T055 按结论补全 `M/commit/OffsetReplayFilter.java` 的位点比较方式（T040 的骨架）；前提不成立且用户选择降级时，改为记录告警并放行
- [X] T056 更新 `T/commit/OffsetReplayFilterTest.java` 覆盖最终的比较方式

**Checkpoint**: 版本 1 的"不丢不重"要么被证实，要么按用户决定降级并写入文档

---

## Phase 8: User Story 5 - 连接不同类型的表目录 (Priority: P2)

**Goal**: 纯目录（含对象存储）与 Hive Metastore 两种目录都可连通、建表、写入

**Independent Test**: 本地目录、MinIO、本地 Hive Metastore 各跑一遍建表与初始同步，结果一致；不支持的目录类型在连接测试时被拒绝（`quickstart.md` 故事 5）

### Tests for User Story 5 ⚠️

- [X] T057 [P] [US5] 写集成测试 `connectors/iceberg-connector/src/it/java/io/tapdata/connector/iceberg/MinioCatalogIT.java`：S3 仓库上建表（自动带 `write.object-storage.enabled=true`）、写入、故障清理 `pending`、读回
- [X] T058 [P] [US5] 写集成测试 `connectors/iceberg-connector/src/it/java/io/tapdata/connector/iceberg/HiveCatalogIT.java`：建库、建表、写入、删表后 Metastore 元数据正确，且 `CatalogHandle.close()` 正确释放连接

### Implementation for User Story 5

- [X] T059 [US5] 扩展 `M/catalog/HadoopCatalogProvider.java`：按 URI scheme 装配文件系统与对象存储凭据（日志/异常脱敏）；新建表指向对象存储时自动带 `write.object-storage.enabled=true`，已有表不改
- [X] T060 [US5] 实现 `M/catalog/HiveCatalogProvider.java`：构造 `HiveCatalog`（`hiveMetastoreUris`、`hiveLockEnabled`）并封装为 `CatalogHandle`（`CachingCatalog` + 原始 `SupportsNamespaces` + `Closeable`）；建库时 database 不存在则经 `namespaces()` 创建
- [X] T061 [US5] 在 `M/catalog/CatalogProviderFactory.java` 注册 Hive 实现，并在 `IcebergConnector.connectionTest` 与 `onStart` 中输出目录连通性、配置合法性与 Java 版本检查（Java 低于 17 报 `ICEBERG_JAVA_VERSION_UNSUPPORTED`）
- [ ] T062 [US5] 调整 `M/catalog/HadoopCatalogProvider.java`、`M/catalog/HiveCatalogProvider.java` 直到 T057、T058 通过

**Checkpoint**: 用户故事 5 可独立验证

---

## Phase 9: User Story 6 - 管理目标表 (Priority: P2)

**Goal**: 自动建库建表；删表、清表与源端一致；不支持的结构变更明确失败

**Independent Test**: 目标表不存在时启动任务确认被建出；源端清表后目标表数据为空（覆盖 V1/V2/V3 分区与非分区表）但结构保留（`quickstart.md` 故事 6）

**Depends on**: Phase 3（建表后要能写入）

### Tests for User Story 6 ⚠️

- [X] T063 [P] [US6] 写测试 `T/service/TableManagementTest.java`：库不存在时建库建表；新表的 `format-version`、主键（`required` + `identifier-field-ids`）、分区、表属性等于配置；已有表写入后结构、分区、属性、格式版本不变；清表后 V1/V2/V3（含分区表）数据全空、结构保留；删表后数据文件被删除且缓存清理；`TapCreateIndexEvent` 被忽略；加/删/改字段事件触发粘性失败 `ICEBERG_DDL_UNSUPPORTED` 且不写入半批数据

### Implementation for User Story 6

- [X] T064 [US6] 在 `M/table/TableResolver.java` 实现 `create`：按需经 `CatalogHandle.namespaces()` 建库，设置 `TableProperties.FORMAT_VERSION`（`defaultFormatVersion`）、`identifier-field-ids`、`partitionSpec`、`tableProperties`，新建表默认带 `write.metadata.delete-after-commit.enabled=true`、`write.metadata.previous-versions-max=100`（对象存储仓库同时带 `write.object-storage.enabled=true`）
- [X] T065 [US6] 在 `M/service/IcebergService.java` 实现 `dropTable`（表锁内先完成未决提交 → `catalog.dropTable(id, true)` → 清理缓存与状态）与 `clearTable`（表锁内先完成未决提交 → V1/V2/V3 分区与非分区表统一用 `table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).commit()`）
- [X] T066 [US6] 在 `M/service/IcebergService.java` 与 `M/IcebergConnector.java` 接通 DDL 事件：`TapCreateTableEvent`、`TapDropTableEvent`、`TapClearTableEvent`、`TapCreateIndexEvent`（`supportCreateIndex` 接受并忽略）；字段级 DDL（`supportNewFieldFunction`、`supportDropFieldFunction`、`supportAlterFieldNameFunction`、`supportAlterFieldAttributesFunction`）及任何其他未支持 DDL 记为粘性失败并抛 `ICEBERG_DDL_UNSUPPORTED`
- [X] T067 [US6] 调整 `M/table/TableResolver.java`、`M/service/IcebergService.java` 直到 T063 通过

**Checkpoint**: 用户故事 6 可独立验证

---

## Phase 10: User Story 7 - 平滑停止与问题排查 (Priority: P3)

**Goal**: 停止时先提交再返回且有等待上限；提交、失败、恢复都有结构化日志且不泄露凭据

**Independent Test**: 有未提交数据时停止，返回后数据可见；最终提交挂起超时后停止失败；日志里能按表名和序号找到提交记录且无明文密钥（`quickstart.md` 故事 7）

### Tests for User Story 7 ⚠️

- [X] T068 [P] [US7] 写测试 `T/service/StopTest.java`：有未提交数据时停止后数据可见且 `CatalogHandle` 被关闭；提交挂起超过 `stopTimeoutSeconds` 时停止以失败返回
- [X] T069 [P] [US7] 写测试 `T/service/LoggingTest.java`：`iceberg_commit`（含 `trigger` 取值 `size`/`time`/`final`/`ddl`）、`iceberg_commit_failure`、`iceberg_recover`、`iceberg_write_rejected` 四类事件的字段齐全（见 `contracts/error-codes.md`），且含对象存储 `accessKey`/`secretKey` 的错误与日志均已脱敏

### Implementation for User Story 7

- [X] T070 [US7] 实现 `M/service/StopController.java`：停止接收新事件 → 各表最终提交 → 关闭写入器、`CatalogHandle` 与文件系统客户端；总预算 `stopTimeoutSeconds`，不可重置
- [X] T071 [US7] 在 `M/commit/CommitCoordinator.java`、`M/service/IcebergService.java` 埋入四类结构化日志事件及凭据脱敏逻辑
- [X] T072 [US7] 调整 `M/service/StopController.java`、`M/service/IcebergService.java` 直到 T068、T069 通过

**Checkpoint**: 全部用户故事可用

---

## Phase 11: Polish & Cross-Cutting Concerns

**Purpose**: 文档、端到端验收与收尾

- [X] T073 [P] 编写连接器文档 `connectors/iceberg-connector/src/main/resources/docs/iceberg_en_US.md` 与 `iceberg_zh_CN.md`：配置说明、版本 1 表的下游读取查询、已知限制（初始同步不覆盖已有主键、新建表时间戳纳秒截断、未提供 before 镜像时的主键修改限制、对象存储上 `HadoopCatalog` 仅支持单写者、Java 17 要求）
- [ ] T074 按 `specs/001-iceberg-connector/quickstart.md` 逐项验证，把结果记入 `specs/001-iceberg-connector/checklists/requirements.md` 的 Notes
- [ ] T075 在引擎内执行 Spec 附录 §17.1 的端到端验收 A1–A10，把验收记录写入 `connectors/iceberg-connector/src/doc/acceptance.md`
- [ ] T076 [P] 用默认微批参数（5000 条 / 10 秒）做一次吞吐压测，把结果写入 `specs/001-iceberg-connector/research.md` 并回填 Spec O-4
- [X] T077 清理：删除实现过程中的临时文件与无用代码，确认 `mvn -pl connectors/iceberg-connector test` 全绿

---

## Phase 12: User Story 8 - 写入 ORC 格式的表 (Priority: P2)

> 2026-12-19 增补。依据 Spec US8、FR-027–FR-031 与附录 §23。O-5、O-6、O-7 尚待用户确认，如结论变化先改 Spec 再调整对应任务。

**Goal**: ORC 表获得与 Parquet 表完全相同的写入能力；每张表的文件格式按规则一次确定，可配置、可预检

**Independent Test**: 连接配置指定 ORC 后，对版本 1、2、3 新建表做初始同步与混合变更，读回结果与同一份数据写进 Parquet 表一致；对事先设为 ORC 的已有表、默认格式不受支持的已有表各验证一次（Spec A11–A14；`quickstart.md` 尚未补故事 8）

**验证关口（Spec §23.7）**: 先于本阶段其余任务，结论不成立时回到 Spec §23 调整方案

- [X] T078 在 `connectors/iceberg-connector/pom.xml` 加入 `org.apache.iceberg:iceberg-orc:1.12.0`，跑 `mvn dependency:tree`：依赖树新增的只有 `iceberg-orc` 一条，ORC 相关构件原本就由 `iceberg-data` 以运行期依赖带入（Spec F15）；`hive-metastore` 仍排除旧版 `orc-core`；现有单元测试全绿
- [X] T079 [P] 验证写入属性对 ORC 删除文件同样生效：**成立**。按文件大小比较会得出错误结论（只含主键的删除文件经 ORC 游程编码后几乎压不动），改为用 ORC 读取器读出文件内的压缩标记，五种编码对数据文件、按主键删除、位置删除全部一致，见 `OrcCompressionTest`
- [X] T080 [P] 验证 ORC 的数据文件在 S3A（RustFS）上可写可读：**成立**（`RustfsSmokeIT` 的 ORC 用例）。已验证 V2 跨提交等值删除、同批位置删除和读回（§23.7 关口 3）
- [X] T081 [P] 验证 1582 年 10 月 15 日之前的时间戳写入 ORC 列后读回一致（Spec R-10）：**成立**，`1000-01-01`、`1582-10-04` 等值在两种格式下均原样读回，无需拒绝逻辑
- [X] T082 [P] shaded jar 从 834,408,590 字节变为 834,587,022 字节，增加 178,432 字节（约 0.02%）；ORC 类原本就在包里，增量来自连接器自身的代码。引擎加载耗时的变化未测
- [X] T083 把 T078–T082 的结论汇总为 `research.md` 的 R-11；任何一项不成立都要先更新 Spec §23

**验证关口结论（2026-12-19）**: 五项全部有记录，结论见各任务与 `research.md` R-11。过程中发现一个与 ORC 无关的既有隐患 Hadoop 文件系统缓存不比较配置，记为 Spec R-12，已修复。

### Tests for User Story 8 ⚠️

- [X] T084 [P] [US8] 写测试 `T/config/DataFileFormatTest.java`，按 Spec §23.2 逐行覆盖：未指定时跟随已有表的默认格式；显式指定时按配置；表的默认格式不受支持时 `ICEBERG_CONFIG_INVALID`；新建表登记最终格式；显式配置与 `tableProperties` 冲突时以配置为准；`write.delete.format.default` 被忽略
- [X] T085 [P] [US8] 写测试 `T/config/IcebergWriteOptionsTest.java`：`fileFormat` 与 `orcCompressionCodec` 的合法值原样保留（大小写、首尾空白归一），非法值报 `ICEBERG_CONFIG_INVALID`
- [X] T086 [P] [US8] 测试矩阵改为整体再跑一遍而不是逐个参数化：`TestFixtures` 建表时统一使用系统属性 `tapdata.iceberg.test.fileFormat` 指定的格式，`pom.xml` 的 surefire 增加第二个执行 `orc-test`，整套单元测试用 Parquet、ORC 各跑一遍；去掉测试里写死的 Parquet 断言（删除文件格式、数据文件后缀）
- [X] T087 [P] [US8] 边界值往返 `T/schema/FileTypeEdgeValueRoundTripTest.java`（1582 年前后的时间戳、微秒精度、`decimal(38)`，两种格式各跑一遍）；全部类型的往返由现有的 `TapTypeMapperTest` 在 ORC 那一轮覆盖（NaN 由类型映射转为空值，不进文件）
- [X] T088 [P] [US8] `src/it/java/.../RustfsSmokeIT.java` 按格式参数化（Parquet、ORC 各一例）：指定 `fileFormat`，建表、写入、读回，断言数据文件后缀与表属性；禁用全局 S3A 缓存后，两轮使用相同桶名、不同端点，未手动驱逐客户端（Spec R-12）
- [X] T089 [P] [US8] 扩展 `T/service/LoggingTest.java`：`iceberg_commit` 带 `fileFormat`；配置与表格式不一致时有一条 `iceberg_file_format_mismatch`，字段齐全且不含凭据

### Implementation for User Story 8

- [X] T090 [US8] 新增 `M/config/DataFileFormat.java`：枚举 `PARQUET`、`ORC`；集中实现 Spec §23.2 的解析、校验、错误消息，以及转成 Iceberg `FileFormat` 与压缩属性名
- [X] T091 [US8] `M/table/TableHandle.java` 增加 `format` 字段；`M/table/TableResolver.java` 在 `load` 与 `create` 返回前解析格式，`create` 把最终格式登记为表属性 `write.format.default`
- [X] T092 [US8] 改 `M/write/RecordAppendTaskWriter.java` 与 `M/write/RecordDeltaTaskWriter.java`：写死的 `FileFormat.PARQUET` 全部换成按表取格式；数据文件与删除文件传同一个格式；增量路径同时覆盖数据与删除文件的压缩属性
- [X] T093 [US8] `M/config/IcebergWriteOptions.java`、`M/config/IcebergConfig.java` 增加 `fileFormat` 与 `orcCompressionCodec` 的解析与校验
- [ ] T094 [US8] `connectors/iceberg-connector/src/main/resources/spec.json` 及其 i18n 键增加两个节点级配置项；`fileFormat` 为下拉（跟随表 / parquet / orc）。**定义已加，剩“在引擎界面确认可选可保存”未做**
- [X] T095 [US8] 提交日志事件增加 `fileFormat`；实现 `iceberg_file_format_mismatch` 告警
- [X] T096 [US8] 更新 `connectors/iceberg-connector/README.md` 与 `src/main/resources/docs/iceberg_{zh_CN,en_US}.md`：支持 Parquet 与 ORC、格式决定规则、O-5 带来的行为变化、ORC 的内存与压缩说明、Hive 早先写出的 ORC 表读回注意事项
- [X] T097 [US8] 完整构建通过：单元测试 Parquet、ORC 各 92 个全绿；集成测试 7 个（`RustfsSmokeIT` 两种格式均通过，共 5 个通过，外部 Hive 和 MinIO 各跳过 1 个）；shaded jar 不含 `org/testcontainers`。**Spec A11、A12 的引擎内验收未做**

### 2026-12-19 正确性回归

- [X] 通过不同表默认格式和异常属性验证 ORC 全量、V2 增量物理文件、读回、告警和跨批次日志。单独验证连接发现包含 Avro 表及按请求分批返回。
- [X] 通过并发测试验证同一源通道的回调先后顺序。忽略缺同步阶段或缺位点的心跳。V1 滚动后只累计剩余段，阶段切换与全量结束均派发就绪位点。
- [X] 对齐 Web 目标节点表级配置、Hadoop 3.4.3 存储协议和时间类型转换。测试覆盖表级值覆盖空节点字段、非法日期及上游变换。

**Checkpoint**: ORC 表与 Parquet 表写入能力对等

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup（Phase 1）**: 无依赖，立即开始
- **Foundational（Phase 2）**: 依赖 Phase 1；**阻塞所有用户故事**
- **US1（Phase 3）**: 依赖 Phase 2
- **US2（Phase 4）**: 依赖 Phase 3（提交路径与位点确认顺序）
- **US3（Phase 5）**: 依赖 Phase 3、Phase 4
- **US4（Phase 6）**: 依赖 Phase 3–5
- **O-2 验证（Phase 7）**: 依赖 Phase 6；其中 T051、T052 可提前到 Phase 2 之后任何时候做，**越早越好**，结论会影响 T040
- **US5（Phase 8）、US6（Phase 9）**: 依赖 Phase 3；彼此独立
- **US7（Phase 10）**: 依赖 Phase 6（覆盖最终提交、恢复日志与 `CatalogHandle` 关闭）
- **Polish（Phase 11）**: 依赖以上全部
- **US8（Phase 12）**: 依赖 Phase 3–6（在现有写入与提交路径上改）；**阻塞所有**：T079–T082 可并行，T083 汇总后才开始 T084 以后的任务

### User Story Dependencies

- **US1**: 最小可用产品，不依赖其他故事
- **US2、US3**: 都依赖 US1 的提交路径；彼此独立
- **US4**: 在 US2、US3 之上补恢复与失败处理
- **US5、US6**: 各自独立，只依赖 US1
- **US7**: 依赖 US4（最终提交、失败与恢复日志）

### Within Each User Story

- 测试先写并确认失败，再写实现
- 写入器先于策略，策略先于服务接入
- 提交层（Phase 2）先于任何写入实现

### Parallel Opportunities

- Phase 1：T003、T004 可并行
- Phase 2：T005–T009、T010–T011、T013–T016 彼此可并行（互为不同包）
- Phase 2 完成后：US5（T057–T062）、US6（T063–T067）可与 US2–US4 并行开发
- US2 与 US3：写入器与策略类互不相干，T031、T032 与 T038、T039 可并行；两者都要改 `IcebergService.java`，接入任务 T034 与 T041 需要串行
