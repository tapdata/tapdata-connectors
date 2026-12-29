# 契约：引擎能力注册与事件处理

连接器入口 `io.tapdata.connector.iceberg.IcebergConnector extends ConnectorBase`，标注 `@TapConnectorClass("spec.json")`。

## 注册的能力

| 能力 | 方法 / PDK 注册 | 说明 |
| --- | --- | --- |
| 连接 | `onStart`、`onStop`、`connectionTest`、`tableCount`、`discoverSchema` | `discoverSchema` 只用于为已有目标表建模，不读取数据 |
| 目标写入与表管理 | `supportWriteRecord`、`supportCreateTableV2`、`supportDropTable`、`supportClearTable`、`supportProcessControlFunction`、`supportAfterInitialSync` | — |
| 索引忽略 | `supportCreateIndex` | 接受并忽略 `TapCreateIndexEvent`，返回成功，不建任何对象 |
| 字段 DDL 显式拦截 | `supportNewFieldFunction`、`supportDropFieldFunction`、`supportAlterFieldNameFunction`、`supportAlterFieldAttributesFunction` | 仅为显式拦截不支持的字段级 DDL（FR-024）：收到即记录粘性失败并抛 `ICEBERG_DDL_UNSUPPORTED`，绝不静默忽略 |

不注册任何读能力（`batchRead`、`streamRead`、`queryByAdvanceFilter` 等）。`spec.json` 必须声明 `flush_offset_callback` 能力。

## 事件处理

| 事件 | 行为 |
| --- | --- |
| `TapInsertRecordEvent` | 取 after 镜像写一行 |
| `TapUpdateRecordEvent` | 先合并 before 与 after（以 after 为准），以下 after 指合并结果。主键未变更：版本 2、3 写 after 镜像并删除同主键旧行；版本 1 追加 after 镜像，标记 `U`。若携带 before 镜像且主键值发生变化：版本 2、3 拆为按旧主键删除 + 按新主键写入；版本 1 拆为旧主键 `D`（before 镜像）+ 新主键 `I`（after 镜像）两行 |
| `TapDeleteRecordEvent` | 版本 2、3：从 before 镜像提取全部主键列写入 equality delete；版本 1：取完整 before 镜像追加一行，标记 `D` |
| `TapCreateTableEvent` | 建库（如需）+ 建表 |
| `TapDropTableEvent` | 先完成该表未决提交，再删表并清理该表缓存与提交状态 |
| `TapClearTableEvent` | 先完成该表未决提交，再清空数据（全版本统一 `newDelete().deleteFromRowFilter(Expressions.alwaysTrue())`），保留结构、分区、属性、格式版本 |
| `TapCreateIndexEvent` | 接受并忽略 |
| 字段级及其他不支持的 DDL 事件（`TapNewFieldEvent`、`TapDropFieldEvent`、`TapAlterFieldNameEvent`、`TapAlterFieldAttributesEvent` 等） | 记录粘性失败并抛出 `ICEBERG_DDL_UNSUPPORTED` |

## 批次准入（`writeRecord`）

一批事件必须满足以下全部条件，否则整批失败且不写入任何数据（不污染缓冲，触发粘性失败）：

1. 同一张物理表（否则 `ICEBERG_BATCH_INVALID`）。
2. 不混有初始同步事件与增量事件，且 `syncStage` 必须为 `INITIAL_SYNC` 或 `CDC`（否则 `ICEBERG_BATCH_INVALID`）。
3. 增量事件（`CDC`）：每条事件 `info` 必须携带非空 `nodeIds`（取 `nodeIds[0]` 作为 `sourceLane`）；若事件携带 `streamOffset`，则 `sourceTime` 必须为 `Long` 且 `flushOffsetCallback` 已绑定（否则 `ICEBERG_OFFSET_MISSING`）。有位点的 CDC 心跳必须同时携带 `nodeIds`、`streamOffset`、`Long sourceTime` 且已绑定 `flushOffsetCallback`（否则 `ICEBERG_OFFSET_MISSING`）；缺少 `info`、`syncStage` 或 `streamOffset` 的心跳以及全量心跳直接忽略。
4. 镜像完整：更新事件必须有 after 镜像。按列用 `after` 覆盖 `before`，显式 NULL 生效。合并后必须包含所有非系统列（含可空列），否则在写入前以 `ICEBERG_IMAGE_MISSING` 拒绝整批。版本 1 删除事件必须有完整 before 镜像；版本 2、3 删除事件 before 镜像必须包含全部主键列（否则 `ICEBERG_IMAGE_MISSING`）。
5. 能确定合法主键：非空（`ICEBERG_PRIMARY_KEY_MISSING`），且主键列均为非浮点基本类型（`ICEBERG_PRIMARY_KEY_INVALID`）。
6. 写入 schema 与表 schema 兼容（`TypeUtil.validateWriteSchema`，不兼容抛 `ICEBERG_BATCH_INVALID`）。

## 位点确认

- 按源通道（`sourceLane`）维护有序回调队列与表提交栅栏：一个位点（含心跳控制事件位点）只有在**该 `sourceLane` 在此之前进入的所有表**对应批次都提交成功后才能确认。
- 确认按事件到达顺序串行逐个调用 `flushOffsetCallback`，不并发、不乱序；回调在释放表锁与协调器锁之后执行。
- 心跳控制事件不产生 Iceberg 提交：若该 `sourceLane` 当前没有未提交数据和在途或排队的回调，可立即确认；若存在未提交数据，则排入该 `sourceLane` 的等待队列，待前置表全部提交后再按序确认。每个通道的队首回调成功后才释放下一条。
- 版本 1 按到达顺序追加所有重放事件，携带相同位点的事件也分别进入对应通道的确认队列。

## 独立测试入口

`IcebergConnector` 只做能力注册与参数转交，全部逻辑在 `IcebergService`。`IcebergService` 的依赖（`CatalogProvider`、`TableCommitter`、`CommitStateStore`、`MicroBatchCoordinator`）都通过构造函数注入，可替换为测试替身。
