# Data Model: Iceberg 目标端连接器

**Date**: 2026-12-11

本功能不新增外部数据库。需要建模的是三类东西：连接器内部的领域对象、保存在引擎 `stateMap` 里的状态、写进 Iceberg 快照摘要的属性。

## 领域对象

### TargetTable（目标表）

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| id | `TableIdentifier`（namespace + table） | 必填 |
| formatVersion | int | 只允许 1、2、3；其他值拒绝写入（`ICEBERG_FORMAT_VERSION_UNSUPPORTED`，FR-025） |
| schema | Iceberg `Schema` | 新建表时主键列必须为 `required`（满足 `Schema.validateIdentifierField`），非主键列为 `optional` |
| identifierFields | `Set<String>` | 必须非空（`ICEBERG_PRIMARY_KEY_MISSING`）；主键列必须为非浮点基本类型（`ICEBERG_PRIMARY_KEY_INVALID`） |
| spec | Iceberg `PartitionSpec` | 版本 2、3 增量阶段：每个分区字段的 `sourceId` 必须属于主键列，否则 `ICEBERG_PARTITION_UPSERT_UNSUPPORTED`（版本 1 不受此限） |
| properties | `Map<String, String>` | 已有表不得被连接器修改 |

### WriteEnvelope（操作事件）

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| op | `INSERT` / `UPDATE` / `DELETE` | 必填；修改主键且带 `before` 镜像的更新事件在上层拆为 `DELETE(before)` + `INSERT(after)` 两个信封 |
| row | `Record`（运行期为 `GenericRecord`） | `INSERT`、`UPDATE` 与版本 1 的 `DELETE` 必填；版本 2、3 的 `DELETE` 可为 null（此时 `key` 必填），否则 `ICEBERG_IMAGE_MISSING` |
| key | `Record`（运行期为 `GenericRecord`，按 `deleteSchema` 主键投影） | 版本 2、3 增量阶段必填（主键列不可为 null，否则 `ICEBERG_PRIMARY_KEY_INVALID`）；纯追加模式可为 null |

### CommitUnit（提交单元）

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| table | `TargetTable` | 一张表；一个单元只对应一张表 |
| seq | long | 每表单调递增，从 1 开始；每次成功提交 +1 |
| files | `WriteResult` | `dataFiles()` 与 `deleteFiles()` 至少一个非空，否则不构成提交单元 |
| commitTarget | `CommitTarget` | 对应 `MicroBatchCoordinator.captureCommitTarget(tableKey)` 的表提交世代快照；提交成功后据此推进各 `sourceLane` 的位点栅栏并释放就绪的 `TapCallbackOffset` |
| lastOffsetText | `String`（可选） | 本微批最后一条带位点事件的字符串形式，仅写入 `tapdata.source-offset` 供排障 |
| trigger | `SIZE` / `TIME` / `FINAL` / `DDL` | 必填 |

### CommitOutcome（提交结果）

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| status | `COMMITTED` / `FAILED` / `OUTCOME_UNKNOWN` | 必填 |
| snapshotId | long | 仅 `COMMITTED` 时有效 |
| cause | `Throwable` | 仅 `FAILED`、`OUTCOME_UNKNOWN` |

状态迁移：一次 `commit()` 只产生一个结果，不可重入。`FAILED` 与 `OUTCOME_UNKNOWN` 都使任务进入粘性失败；后者不得重试（FR-014）。

### MicroBatch（微批）

每张表一个。计数达到 `microBatchMaxRecords`（默认 5000，上限 `1 << 24`）或距上次提交达到 `commitIntervalMs`（默认 10000）即触发。多表共享同一 `sourceLane` 时，协调器按 `sourceLane` 维护有序位点保留队列与各表已提交世代栅栏，仅当某保留位点之前涉及的全部表都已提交成功后才释放回调（含心跳控制事件）。

## 连接器状态（引擎 `stateMap`）

| 键 | 值 | 写入时机 | 读取时机 |
| --- | --- | --- | --- |
| `iceberg.commit-user` | JSON `{version, commitUser}` | 任务首次启动，`putIfAbsent` | 每次启动 |
| `<tablePrefix>.seq` | JSON `{version, nextSeq}` | 提交成功后、位点回调前；启动恢复若发现快照序号更大则同步 | 启动恢复 |
| `<tablePrefix>.pending` | JSON `{version, seq, files: [path, ...]}` | `WriteStrategy.complete()` 后、`operation.commit()` 前写入；`COMMITTED` 时清除；`FAILED` 清理文件后清除；`OUTCOME_UNKNOWN` 保留 | 启动恢复 R3 |
| `iceberg.lane.<lane>.offset` | JSON `{version, offset}` 或位点序列化形式 | 提交成功后、位点回调前；仅版本 1 | 重放过滤 |

内存中的表锁、写入器和微批栅栏均以 Iceberg `TableIdentifier` 为键。单层非空命名空间和表名都不含点时，`<tablePrefix>` 沿用 `iceberg.table.<namespace>.<table>`。其余标识使用 `iceberg.table-v2.` 加每层命名空间和表名的 `长度:原文`（Java UTF-16 长度），例如 `3:a.b1:c` 与 `1:a3:b.c`。升级时不读取或清理归属不明的旧键，按本表快照恢复序号。若历史快照已过期或存在旧 pending，升级前需核对每张表的序号和文件归属。

约束：

- `version` 当前为 1；读到其他版本或无法解析时任务失败：`ICEBERG_STATE_CORRUPTED`。
- `commitUser` 一旦生成不可变；保存时发现它变了，说明有别的写者占有该任务状态，任务失败：`ICEBERG_STATE_CORRUPTED`。
- `nextSeq` 不得倒退，否则 `ICEBERG_STATE_CORRUPTED`。
- 每次写入后读回核对，不一致即失败：`ICEBERG_STATE_CORRUPTED`。
- 启动时的起始序号 = `max(stateMap 中的 nextSeq, 表内本提交者最新快照的 tapdata.commit-seq + 1)`（首次启动且无快照时为 1）。
- R3 清理判定：若 `pending.seq < startingSeq`，说明该批次已在 Iceberg 生效，**不得删除文件**，仅清除 `pending`；若 `pending.seq >= startingSeq`，说明该批次未提交成功，通过 `table.io().deleteFile(path)` 逐一删除 `pending.files`（忽略已不存在的文件），然后清除 `pending`。

## 快照摘要属性（Iceberg 快照）

| 键 | 值 | 用途 |
| --- | --- | --- |
| `tapdata.job-id` | 提交者 ID | 启动恢复时沿快照父链查找本任务的提交 |
| `tapdata.commit-seq` | 提交序号的十进制字符串 | 恢复时取最大值 |
| `tapdata.source-offset` | 本微批最后一个位点的字符串形式 | 仅排障，不用于恢复判定 |

连接器属性统一加 `tapdata.` 前缀：与 Iceberg 内部属性重名时会被内部属性覆盖。

## 版本 1 表的系统列

| 列名 | 类型 | 约束 |
| --- | --- | --- |
| `_tapdata_op` | string，可选（`required = false`） | 必须存在，不可关闭；取值 `I` / `U` / `D`；与源字段或排序辅助列同名时 `ICEBERG_OPERATION_FIELD_CONFLICT` |
| `_tapdata_op_ts` | long，可选（`required = false`） | 默认开启；每表内跨微批、跨重启严格单调递增，编码为 `(commitSeq << 24) \| (rowIndex & 0xFFFFFFL)`（单微批行数上限 `1 << 24`）；可改名，设为空串即关闭（Spec O-1）；与源字段或标记列同名时 `ICEBERG_OPERATION_FIELD_CONFLICT` |
