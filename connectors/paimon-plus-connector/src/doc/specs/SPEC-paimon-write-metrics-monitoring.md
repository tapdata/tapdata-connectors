# Spec：Paimon 写入链路监控架构与场景化指标策略 — V1.7

> **Spec ID**：`paimon-write-metrics-monitoring`
> **版本**：V1.7（Revised per Codex R1–R7 Reviews — 待 R8 定向终审准入）；**日期**：2026-12-21
> **目标模块**：`tapdata-connectors / connectors/paimon-plus-connector`
> **代码基线**：connector `develop` (`5e4fea9f2a8c4324b19b8f2ca579bbd722639d11`)；Apache Paimon `1.3.2` (`release-1.3.2` / `c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`)
> **关联设计产物**：[plan.md](../../../tasks/write-metrics-monitoring/plan.md) · [research.md](../../../tasks/write-metrics-monitoring/research.md) · [data-model.md](../../../tasks/write-metrics-monitoring/data-model.md) · [metrics-spi.md](../../../tasks/write-metrics-monitoring/contracts/metrics-spi.md) · [quickstart.md](../../../tasks/write-metrics-monitoring/quickstart.md) · [tasks.md](../../../tasks/write-metrics-monitoring/tasks.md)
> **关联契约**：本文遵循并不得破坏 [`SPEC-paimon-spill-sync-graceful-stop.md`](SPEC-paimon-spill-sync-graceful-stop.md)（STOP 预算、取消来源证明与锁纪律）与 [`SPEC-paimon-spill-owner-isolation.md`](SPEC-paimon-spill-owner-isolation.md)（Spill 租约与非阻塞审计），并兼容现行 `PaimonStopResources` 5 秒后台保留资源恢复（`PaimonService#recoverRetainedResources`）。

---

## 1. 目标与背景（Objective）

### 1.1 问题背景
当前 `paimon-plus-connector` 尚未向 Paimon 1.3.2 内核注入 `MetricRegistry`，也缺少 Connector 层的写入速率、微批积压、小文件合并（Compaction）在途与退化状态观测。在全量同步（`INITIAL_SYNC`，默认直到 `afterInitialSync` 才触发 Commit）、增量微批（`CDC`）及后台异步 Compaction 期间，研发与运维难以通过日志快速定位写入慢、内存缓冲频繁抢占、Level0 文件积压或 Commit 重试等问题。

### 1.2 核心目标
在 `paimon-plus-connector` 内建立一套**采集与输出彻底解耦、Connector 路径全非阻塞、纯 SPI 零新依赖**的写入链路监控架构：
1. **统一采集与内核防错**：通过代次隔离、三层异常隔离的 `PaimonMetricsRegistry` 接入 Paimon 1.3.2 原生内核指标，并在 Connector 写路径、微批协调器、提交状态机与 `PaimonCompactionExecutor` 补齐内核缺失的吞吐、逻辑提交关联与任务级生命周期指标。
2. **场景化分级输出（V1）**：一期实现 `LogMetricsSink`——**引擎侧 `TapLogger`（`TAG=PaimonMetrics`，由 Tapdata Engine 路由至引擎控制台 `PDK` logger）结构化日志为主通道**，按常规写入、Commit、Compaction（小文件合并）、阶段里程碑、异常退化及非提交诊断等场景精准输出对应指标；**Tapdata 任务 `Log` 为副通道**，仅输出阶段里程碑汇总与冷却限流退化告警。**所有 Connector 监控输出通道（`TapLogger`、任务 `Log`、外部 `Sink`）全部经 `PaimonMetricsDispatcher` 有界非阻塞异步执行**（内核 `MetricUtils.safeCall` 固有同步路径边界明确界定见 §3.3 & §4.3）。
3. **面向 Prometheus 演进（V2 Pull 适配基础）**：一期在采集层提供只读线程安全原语（单调 `ReadOnlyCounter`、`ReadOnlyGauge`、原子一次性快照 `ReadOnlyHistogram#snapshot()`）、`MetricScopeId` 代次所有权、含 `warehouse` 的低基数标签与单 Service 序列预算，为二期对接 Pull 型 Prometheus `CollectorRegistry` / Micrometer 奠定适配契约（V2 Pushgateway 生命周期协议与 Engine 级跨任务标签治理另行设计）。

### 1.3 核心诊断问题（On-Call Questions）
1. **写入快不快？卡在哪？** —— 各活跃表逻辑写入 TPS、DML 分布、经路由发往 Paimon 原生写入的行数（`emittedRows`）、单批耗时、待提交微批行数、`writerBuffer` 水位与抢占增量，以及服务级 Offset Callback 延迟与发布状态。
2. **提交稳不稳？有没有重试或状态保存异常？** —— 每次逻辑提交的原生确认状态、状态保存状态、逻辑结论、触发原因、端到端与内核耗时分布、真实内核重试次数（区分双快照）与 Connector 恢复次数、确认文件与记录增量。
3. **小文件合并有没有在跑、效果如何、会不会拖垮任务？** —— 单次合并前后文件数与字节数、耗时、长耗时在途进度、真实等待/运行任务数、Level0 积压与回绕安全单调时钟 60s 忙碌度。
4. **全量完成与任务停止时整体表现如何？有没有退化？** —— 独立作用域账本输出的阶段里程碑总账单与冷却限流退化告警。

### 1.4 用户故事与优先级（User Stories）

| Story ID | 优先级 | 目标场景 | 独立验收标准（Independent Test Criteria） |
| :--- | :---: | :--- | :--- |
| **US1（MVP）** | **P1** | 配置化开关、内核安全接入、严格非阻塞单消费者终态冻结与常规写入 3 分钟心跳 | 节点级 `enableMetrics=true` & `metricsReportIntervalSeconds=180` 生效；真实 Paimon 1.3.2 表写入到期仅对活跃表输出 `write_heartbeat`（无合并活动不含 compaction 字段）+ 1 条 `service_heartbeat`（含服务级 Offset Callback 统计），空闲表静默，任务 `Log` 为 0；`enableMetrics=false` 不注入 Registry 且零控制线程；STOP 监督线程严格 O(1) 无锁发布冻结并 `LockSupport.unpark` 唤醒专用单消费者控制线程完成唯一定稿，结合 `lifecycleDrainWip` 单消费者交接消除写者竞态（M19/M20）；表关闭/DDL/构造回滚/后台恢复注销 100% 幂等归零 |
| **US2** | **P1** | Commit 正交关联模型、实时打印、10s 节流与合并落地联动 | 正交拆分 `NativeCommitStatus` / `StateSaveStatus` / `LogicalCommitStatus`，保留 `STATE_SAVE_FAILED` 下的原生确认与重试证据（M04）；双快照 `APPEND+COMPACT` 证实零内核重试（M01，告警验证见 US4）；APPEND 成功 COMPACT 失败不虚报合并落地（M02）；`filterAndCommit(0)` 不复算文件数（M03）；无新鲜确认报告的提交绕过节流且省略确认型重试/文件字段；`<10s` 已证实普通提交聚合成 `commit_summary`；覆盖 `FINAL_COMMIT`、Changelog-only 与经 `CommitMessageImpl` 安全提取的 Index-only Compact |
| **US3** | **P1** | Compaction 小文件合并专项监控（平时静默 + 完成/30s 节流 + 30s 在途心跳） | 平时零噪音；零共享 `ConcurrentHashMap` 分离 Layer 1 必达直接句柄任务登记/退场清理与 Layer 2 受冻结保护统计发布（冻结后迟到终结仍 100% 清理 `runningTask`/`waitingTasks`/`runningTasks`，M08/M09/M10）；完成输出 `compaction_completed`（`<30s` 小合并聚合 `compaction_summary`，`>=30s` 慢合并或 `>=256 MiB` 大合并直出）；运行 `>=30s` 按 30s 输出 `compaction_in_progress`；回绕安全单调 `SlidingBusyWindow` |
| **US4** | **P2** | 阶段里程碑汇总、10 类冷却告警与非提交诊断（双通道） | `InitialSyncStats` / `ServiceLifetimeStats` 支撑 `afterInitialSync`（含空表）与 `Terminal` 唯一定稿完整 `SERVICE_STOP_SUMMARY`（含全部诊断计数器）双写；10 类告警按 `(tableKey, alertCode)` 原子冷却 300s 限流、仅新鲜有效采样推进连续越界（M16）、抑制数即时单点结算且 LRU 淘汰不丢账（M27）、双快照真实零 `COMMIT_RETRY` 告警（M01）；`FinalCompactionDecision` 基于 `FinalAttempt#hasInitialPrepareBudget()`（不可变 `allowance > 0`）区分初始预算不足与首次采样前取消（M11）；非提交粘滞失败输出 `diagnostic_failure` 不混入 `COMMIT_FAILED`；常规事件零泄漏到任务 `Log` |
| **US5** | **P2** | 只读 Prometheus SPI 契约、6 类表形态与全通道故障/STOP 隔离 + 开销基准 | 覆盖 6 类表形态 + `write-only=true` 及全部 5 个桶策略 `emittedRows`（含 `DEDUPLICATE` 且旧分区已有索引不变主键下的 `KEY_DYNAMIC` 2/3 次原生调用，M25）；`RecordingPrometheusSink` 验证单调 Counter、并发一致原子 `HistogramSnapshot`（M17/M24）、含规范存储端点的 `warehouse` 异库/异端点隔离及同库多 Service 隔离（M18）、DDL 迟到注销安全（M14）与邮箱溢出/普通生命周期回调失败自动退避对账归零（M23）；验证阻塞/抛错 SLF4J/TapLog/Sink、原生 Timer 异常边界（M05–M07, M21, M22, M26）与同基线开销对比 |

---

## 2. 技术栈与执行命令（Tech Stack & Commands）

- **编译与运行**：生产代码严格 Java 8（`<release>8</release>`），测试代码 Java 11（`<testRelease>11</testRelease>`），构建环境 JDK 17 + Apache Maven 3.9.16。
- **V1 依赖红线**：零新增第三方生产依赖（`paimon-core:1.3.2`、`paimon-common:1.3.2`、传递 `slf4j-api` 且 shade 排除 `org/slf4j/**`、Tapdata PDK `Log`）。
- **验证命令**：严格按 [`quickstart.md`](../../../tasks/write-metrics-monitoring/quickstart.md) 执行定向测试 + 防假绿 Surefire XML 校验 + `clean package` + 唯一 Shade Jar 与编译依赖树校验。

---

## 3. Paimon 1.3.2 内核指标审查与边界声明（Kernel Audit）

### 3.1 内核原生 MetricGroup 盘点（4 组 / 42 个指标：37 Gauge + 3 Counter + 2 Histogram）
逐行核对自 `paimon-core-1.3.2-sources.jar`（`release-1.3.2@c05f7d1f`）：

| MetricGroup | 挂载入口 | 指标与 V1 处理策略 |
| :--- | :--- | :--- |
| **`compaction`** (`CompactionMetrics`, 10 Gauge + 3 Counter) | `TableWriteImpl#withMetricRegistry` (L243) → `AbstractFileStoreWrite` (L473) | 仅 `KeyValueFileStoreWrite` (L296) 和 `BucketedAppendFileStoreWrite` (L98) 在 `write-only=false` 时建 `Reporter`。**V1 策略**：① `maxLevel0FileCount`/`avgLevel0FileCount`/`maxTotalFileSize`/`avgTotalFileSize`/`avgCompactionTime` 由写/关闭独占线程节流采样入 `KernelGaugeSnapshot`（仅 `level0Supported` 有效）；② `max/avgCompactionInputSize`/`OutputSize` 由非 volatile worker 字段维护，**刻意由 Connector `PaimonCompactionObserver` 精确单次 `CompactResult` 指标替代**，不做跨线程读；③ `compactionThreadBusy`（`CompactTimer`）**刻意由 Connector 回绕安全 `SlidingBusyWindow` 替代**，绝不跨线程轮询；④ `compactionQueuedCount`/`TotalCount`/`CompletedCount` 经 `LongAdder` 承载，`compactionQueuedCount` 仅作诊断参考 `nativeQueuedCount`，权威排队/运行数由 Connector `waitingTasks`/`runningTasks` 提供。 |
| **`writerBuffer`** (`WriterBufferMetric`, 4 Gauge) | `MemoryFileStoreWrite#withMetricRegistry` (L136) | 覆盖全部写模式；首次 `notifyNewWriter` 前 `writeBufferPool == null` 返回 `-1`（不可用，绝不归零）。全部 4 项在独占上下文节流采样入 `KernelGaugeSnapshot`。 |
| **`commit`** (`CommitMetrics`, 17 Gauge + 1 Histogram) | `TableCommitImpl#withMetricRegistry` (L162) → `FileStoreCommitImpl` (L419, L587, L672) | 全部 17 Gauge（含 `lastChangelogFilesAppended` / `lastChangelogRecordsAppended` / `lastChangelogFileCommitCompacted` / `lastChangelogRecordsCommitCompacted`）在提交线程确认 `kernelReportFresh == true` 时一次性读入不可变 `CommitMetricSnapshot`；`commitDuration` 由 `PaimonDualHistogram` 承载并驱动 `kernelCommitReportSeq`。双快照 `APPEND+COMPACT` 无重试时 `attempts=2, generatedSnapshots=2`。 |
| **`scan`** (`ScanMetrics`, 6 Gauge + 1 Histogram) | `AbstractDataTableScan#withMetricRegistry` (L153) → `SnapshotReaderImpl` (L295) | V1 在 `PaimonMetricsRegistry#openReadScan` 预留，V2 实现读链路策略。`InnerTableRead#withMetricRegistry` (L72) 为空默认实现。 |

### 3.2 内核未提供、由 Connector 补齐的指标与明确口径
1. **逻辑事件与原生路由行数分账（解决 R2-P1-04 / R3-P1-03 & M25）**：
   - `records`（`ins + upd + del`）：`PaimonService#writeRecordsWithStreamWriteInternal` 成功接受的逻辑 DML 事件数（与 `PaimonMicroBatchCoordinator` 一致）。
   - `emittedRows`：在 `AbstractPaimonBucketWriterStrategy` 统一提供受保护原生写入接缝 `emitToNativeWriter(InternalRow)` / `emitToNativeWriter(InternalRow, int bucket)`，由**全部 5 个具体策略**（`HashFixed`、`HashDynamic`、`KeyDynamic`、`BucketUnaware`、`Postpone`）统一经此调用 `delegate.write(...)` 并计数。`M25` 明确拆分三类独立前提（其他 `MergeEngine` 遵循 Paimon `ExistingProcessor:64–71` 各自路由）：
     - ① `KEY_DYNAMIC` 跨分区更新（无 `UPDATE_BEFORE`）：`merge-engine=deduplicate`、旧分区索引存在、主键不变且关闭主键更新检测 → `2` 次原生调用；
     - ② `KEY_DYNAMIC` 跨分区更新（携带 `UPDATE_BEFORE`，`Service:1990–1996`）：`merge-engine=deduplicate`、旧分区索引存在且主键不变 → `3` 次原生调用；
     - ③ 主键变更（`DELETE + INSERT`）：开启主键更新检测、提供完整 `before` 且新主键无跨分区冲突 → `2` 次原生调用。
     Paimon 1.3.2 `TableWriteImpl#writeAndReturn` (L184–193) 的内部 `RowKindFilter` 无返回计数，故 `emittedRows` 严格定义为**“经 Connector 与 GlobalIndexAssigner 路由后提交给原生 `StreamTableWrite#write` 的调用行数”**。
2. **服务级 Offset Callback 协调指标与监控准入线性化点（解决 R2-P1-04 / R3-P1-06 / R4-P1-04 & M26）**：
   - `PaimonMicroBatchCoordinator.CallbackReservation` 按 source lane 归属并可跨多表，因此 Offset Callback 指标归属 **Service 级**（输出于 `service_heartbeat`、`service_stop_summary` 与服务级 Prometheus 指标，不归因到单表 `write_heartbeat`）。
   - 在 `PaimonService#executeCallbacks` (L1577–1586) 区分 3 项结果：`offsetCallbacksSucceeded`、`offsetCallbacksFailed`（`callback.accept` 异常）、`offsetCallbackPublishFailed`（`callback.accept` 返回后 `checkAction` 或 `completeCallback` 抛错），严禁记录 offset 内容。
   - **统计线性化点契约（不在 `gate` 内反向取监控锁）**：全部 Connector 监控统计（写/提交/合并/Callback）统一以**监控准入点**（`lifecycleRwLock.readLock()` 校验 `!freezeRequested && !stopController.isFinished()`）作为线性化点，绝不在 `PaimonStopController.gate` 内调用监控协调器或获取监控锁。因此 `M26` 显式覆盖三条确定性路径：① 冻结前完成并准入 → 准确计入三态账本；② `completeCallback` 业务发布成功但线程在监控记账前暂停、期间发生 STOP 冻结并定稿 → 恢复后观察到 `freezeRequested=true` 确定性丢弃（零终态后账本篡改、零 `gate` 反向锁）；③ 冻结后在途返回（`PaimonBoundedStopTest:96–118`）→ `checkAction` 抛 `FrozenException` 后由冻结拦截。
3. **单次 Compaction 权威追踪**：由 `PaimonCompactionObserver` 提供 `waitingTasks` / `runningTasks` / `outstandingTasks`、单次 `CompactResult` 文件与字节统计（与 Commit 级持久化统计分账）及 `SlidingBusyWindow` 忙碌度。

### 3.3 已确认的 Paimon 1.3.2 内核风险与边界声明（共 7 项）
1. **非线程安全 `HashMap`**：`CompactionMetrics.reporters` (L68) 与 `AbstractFileStoreWrite.writers`（`MemoryPoolFactory#usedBufferSize` L99–106）禁止跨线程读取。
2. **非 volatile 内核字段**：`ReporterImpl.compactionInputSize/OutputSize` 与 `CommitMetrics.latestCommit` 不做跨线程裸读。
3. **启用原生 Registry 带来的 `CompactTimer` 固有边界（解决 R2-P0-01 & M21）**：
   - Paimon 1.3.2 `TableWriteImpl#withMetricRegistry` 启用 `CompactionMetrics` 后，`CompactTask.call()` 会内部调用 `CompactTimer#start/finish`（读 `System.currentTimeMillis()`）。我们**绝不**从其他线程轮询 `CompactTimer`，彻底消除跨线程触发风险；唯一剩余内核路径是运行期间宿主机墙钟回拨（NTP 阶跃）触发 `CompactTimer` 异常，由 Paimon `MetricUtils#safeCall` (L26–31) 在 Compaction worker 上同步调用 `logger.warn`（与 Paimon 自身 `FileStoreCommitImpl:414` `LOG.info` 及既有 `Service:1536` 同属原生同步日志边界）。
   - **架构防护与降级**：① Connector 侧全部监控通道严格异步非阻塞；② 即使 Compaction worker 阻塞于原生日志，`PaimonStopController` 监督线程不碰同步日志，仍按预算超时并安全进入 `FAILED_RETAINED`（由 `M21` 验证）；③ `enableMetrics=false` 完全不调用 `withMetricRegistry`，可作为应急降级开关。
4. **默认 `SimpleCounter` 非线程安全**：替换为 `LongAdder`。
5. **`MetricGroup` 泄漏**：`FileStoreCommitImpl#close` (L1745) 不关闭 `CommitMetrics`，由 `TableMetricScope` 统一幂等注销。
6. **原生 `finally` 回调异常污染业务**：`PaimonManagedMetricGroup` 与 `PaimonDualHistogram` 实施全方法非致命异常隔离（含 `AssertionError`），失败返回类型安全 NOOP。
7. **`CommitStats` 口径差异**：`lastTableFilesCommitCompacted` 为删除+新增 manifest entry 总数、`lastDeltaRecordsCommitCompacted` 为合并前后记录总数，严禁与 CompactTask 级统计混加。

---

## 4. 总体架构与并发/锁序/生命周期不变量（Architecture & Invariants）

### 4.1 严格单向锁层次（区分既有业务锁与新增监控锁，解决 R2-P1-02 / R3-P1-05）
本规范不改变既有业务锁内部层次（例如 `Service:1193–1202` 在表级 `commitLocks` 内调用 `synchronized PaimonTableWriteContext`），但对**所有新增监控组件**施加严格单向无环约束：**Level 0（既有业务锁组）→ Level 1（既有协调/执行锁）→ Level 2（`PaimonStopController.gate`）→ Level 3a（`lifecycleRwLock`）→ Level 3b（单组件监控叶锁）→ Level 4（`PaimonMetricsDispatcher` 队列锁）**，严禁任何反向获取：

| Level | 锁范围 | 允许操作与禁令 |
| :---: | :--- | :--- |
| **Level 0** | 既有业务锁组：`PaimonService` monitor、`commitLocks`、`PaimonTableWriteContext` monitor | 保持既有业务锁序不变；独占上下文可按节流采样原生 Gauge 发布 `volatile KernelGaugeSnapshot` |
| **Level 1** | 既有协调/执行锁：`PaimonMicroBatchCoordinator.lock`、`PaimonCompactionExecutor.controlLock` | `peekMetricsSnapshot(tableKey)` 在 `Coordinator.lock` 内只 `tables.get()` 并复制 3 个标量（禁进入 Level 2–4）；Compaction 任务追踪**完全不使用共享 `ConcurrentHashMap`**（彻底消除 CHM 桶锁间接/直接阻塞，解决 R6-P0-01 & R7-P0-01）：`controlLock` 内 `onSubmitted` 仅创建直接句柄 `ActiveCompactionTask`（`AtomicInteger state = WAITING`）并原子递增 `AtomicLong waitingTasks`（若 `0→1` 则无锁 `LockSupport.unpark` 提前唤醒控制线程，零共享 Map、零 Level 3–4 锁）；`onSubmissionRolledBack` 与锁外 `cancelForStop` 触发的 `CANCELLED_BEFORE_START` 均**仅通过直接句柄执行无锁 CAS `state.compareAndSet(WAITING, FINALIZED)` + `waitingTasks.decrementAndGet()`**（严禁触碰任何共享 Map 或 Level 3a/3b/4 锁）；单 worker 执行器的运行任务由单一无锁 `AtomicReference<ActiveCompactionTask> runningTask` 持有（在 worker 线程 `onStarted` 写入 `startedAtNanos` 后以 `CAS(WAITING→RUNNING)` 安全发布，并在 worker `onTerminal` 无条件 `compareAndSet(handle, null)` 清理）。注：无锁保证限定于新增监控调用链，既有 `cancelForStop` 仍保留原有 `controlLock` 与 `delegate.shutdownNow()` |
| **Level 2** | `PaimonStopController.gate` | **纯内存短门禁**：仅发布 `terminal`、`finished=true` 与唯一局部变量 `notifyWinner`；**严禁**调用 Coordinator/Executor/Sink/IO 或获取 Level 3–4 锁 |
| **Level 3a** | `PaimonMetricsCoordinator.lifecycleRwLock`（`ReentrantReadWriteLock`） | `readLock()` 保护普通事件准入、纯内存账本更新与 Level 4 非阻塞入队（入口前置无锁快检 `freezeRequested \|\| isFinished()`，控制线程心跳 tick 先于锁外调 Level 1 `peekMetricsSnapshot` 再取 `readLock()` 复检）；**`writeLock()` 仅允许由专用 `metricsControlThread` 与非监督线程的单消费者 `drainCloseAsSingleConsumer` 获取，STOP 监督线程严禁获取 `lifecycleRwLock` 或任何调度器/队列锁**。**严禁**在 `lifecycleRwLock` 内获取 Level 0/1/2 锁或执行任何阻塞 I/O |
| **Level 3b** | 单组件监控叶锁（`WindowStats` / `ThrottledBatchState` / `AlertMetricsPolicy` / `SlidingBusyWindow` / `PaimonDualHistogram`） | 仅做纯内存算术与不可变快照拷贝；**严禁**嵌套另一个 Level 3b 锁，**严禁**获取 Level 0–2 锁，**严禁**在持锁内调用 Dispatcher 或 I/O |
| **Level 4** | `PaimonMetricsDispatcher` 队列/邮箱锁（`taskQueueLock` / `mailboxLock`） | 仅做有界非阻塞入队、原子水位准入或溢出屏障更新；异步分发工作线程在锁外调用 SLF4J / TapLog / Sink |

### 4.2 严格无锁监控触发 + 单消费者控制循环线性化协议（解决 R2-P0-02 / R3-P0-01 / R4-P0-01 / R5-P0-01 / R5-P1-01 / R6-P0-01 / R6-P1-01 / R7-P0-01 & M19/M20）
- **摒弃 `ScheduledThreadPoolExecutor`，改用专用 `LockSupport.parkNanos` 单线程控制循环（`metricsControlThread`，根 `ThreadGroup` + `TCCL=null` + `daemon`）与显式 JLS §17.4.5 内存可见性契约**：
  - **跨线程协调字段可见性声明（全量 `volatile` / `Atomic*`）**：`volatile Terminal pendingTerminal`（严格先于 `freezeRequested` 写入）、`volatile boolean freezeRequested`、`volatile boolean resourcesCloseRequested`、`volatile boolean terminalFinalized`、`volatile boolean resourcesClosed`、`volatile Thread controlThread`、`volatile boolean controlExited`（启动前初值 `true`，`start()` 启动控制线程内置 `false`，终态定稿释放 `writeLock` 后置 `true`）、`final AtomicInteger lifecycleDrainWip = new AtomicInteger(0)`。
  1. **门禁内发布（Level 2）**：`PaimonStopController` 在 `synchronized (gate)` 内唯一一次 `false → true` 翻转 `finished = true` 并写入 `terminal`（局部 `notifyWinner = true`），释放 `gate`、执行 `completed.countDown()` 后，仅由 `notifyWinner == true` 的唯一线程在锁外调用**新增监控链严格 O(1) 全无锁**的 `onTerminal(terminal)`（异常隔离）。
  2. **STOP 监督线程新增监控链严格全无锁触发（`onTerminalFreezeRequested`，解决 R5-P0-01 / R6-P0-01 / R7-P0-01）**：
     - 仅执行三条无锁指令：`this.pendingTerminal = terminal; this.freezeRequested = true; LockSupport.unpark(this.controlThread);`（**零 `ScheduledThreadPoolExecutor.shutdownNow()` 内部锁、零 `lifecycleRwLock`、零多表刷桶循环、零 Level 4 队列锁**）。
     - Compaction 追踪全程**无共享 `ConcurrentHashMap`**（`onSubmitted`/`onSubmissionRolledBack`/`CANCELLED_BEFORE_START` 全部仅为直接句柄 `ActiveCompactionTask.state` CAS + `AtomicLong waitingTasks`，`runningTask` 为单一 `AtomicReference`），既杜绝监督线程取消回调直接等待桶锁，也杜绝 `controlLock` 内 `onSubmitted` 间接等待 worker 桶锁（R7-P0-01）。
     - `M19` 暂停**竞争路径持锁者**——包括已准入 `readLock` 读者、控制循环执行者、Dispatcher 队列锁持有者，以及“worker A 正在终结退出 + close worker C 在 `controlLock` 内执行 `onSubmitted` + STOP 监督线程发起 `cancelForStop` 取消任务 B 与 `onTerminal`”三方竞争场景——验证 STOP 监督线程仍独立按预算返回；随后释放竞争者，验证唯一 `SERVICE_STOP_SUMMARY` 定稿与活跃计数归零。
  3. **唯一单消费者终态定稿、`LockSupport` 退出谓词、提前截止点唤醒与中断防空转（`metricsControlThread`，解决 R6-P1-01 & R7-P2-01）**：
     - 正常事件入口先做无锁快检 `if (freezeRequested || state == TERMINAL_FROZEN || state == RESOURCES_CLOSED || stopController.isFinished()) return;`，再进入 `lifecycleRwLock.readLock()` 复检并完成纯内存更新与 Level 4 非阻塞入队。
     - **提前截止点重新调度（R7-P2-01）**：当控制线程按默认 180s 心跳 `parkNanos` 期间新产生更早截止点（10s Commit 节流桶开启、30s Compaction 节流桶开启、`waitingTasks` `0→1` 触发 30s 队列检查、或任务进入 `RUNNING` 触发 30s 在途心跳）时，调用无锁 `notifyEarlierDeadline()`（`LockSupport.unpark(controlThread)`）立即唤醒控制线程重算最小截止点，无需等待后续业务事件。
     - **退出谓词与非终态中断清理（R6-P1-01 & R7-P2-01）**：`metricsControlThread` 每次从 `LockSupport.parkNanos` 返回后（无论超时、中断、`unpark` 或伪唤醒）**必须先重检终态谓词 `if (freezeRequested || stopController.isFinished()) break;`**；若非终态且 `Thread.interrupted()` 为 `true`，立即清除非终态中断标志并再次复检终态谓词后继续正常截止点循环（防止 OpenJDK `Parker::park` 在中断标志残留时连续立即返回造成空转），**唯有终态谓词为真才允许退出周期循环进入定稿**。
     - 退出周期循环后，独占获取 `lifecycleRwLock.writeLock().lock()` 排空所有已准入微秒级读者，取 `t = (pendingTerminal != null) ? pendingTerminal : stopController.terminal()`，置 `state = TERMINAL_FROZEN`，刷出待发节流桶，定稿唯一 `SERVICE_STOP_SUMMARY` 并入队。随后置 `terminalFinalized = true`，通知 `dispatcher.onTerminalFrozen()` 并释放 `writeLock()`。
  4. **写者交接零遗漏单消费者关闭与统一关闭顺序（`lifecycleDrainWip` + `volatile` Dekker 协议，解决 R5-P1-01 & R6-P1-01 & M20）**：
     - `metricsControlThread` 完成终态定稿并释放 `writeLock()` 后，**先**写入 `volatile controlExited = true; volatile controlThread = null;`，**随后**无条件调用单消费者 `drainCloseAsSingleConsumer()` 并退出线程（进入 `FAILED_RETAINED` 后不留常驻线程）。
     - 正常 `close()` 清理或 5 秒后台 `recoverRetainedResources()` 调用 `onResourcesClosed()`：**只做** `volatile resourcesCloseRequested = true;` + `LockSupport.unpark(ct)`（若仍在循环）+ 检查 `if (this.controlExited) drainCloseAsSingleConsumer();`。**提前到达的 `onResourcesClosed()` 严禁直接关闭 Sink 或释放引用**，仅保留请求由定稿后的单消费者统一按序关闭！
     - `drainCloseAsSingleConsumer()` 采用无锁 `AtomicInteger lifecycleDrainWip` 单消费者循环（`getAndIncrement() == 0` 胜出者 `do { if ((!started || terminalFinalized) && resourcesCloseRequested && !resourcesClosed) { writeLock -> performResourceCloseLocked(); } missed = addAndGet(-missed); } while (missed != 0);`）。**注册表与外部 Sink 的关闭动作**（注销残余 `TableMetricScope`、触发各外部 Sink 立即唤醒与最终关闭对账屏障并 `sink.close()`、断开对 `PaimonService`/Collector/原生 Gauge 的强引用）均统一且仅由 `performResourceCloseLocked()` 在 `terminalFinalized == true`（或构造未启动回滚）之后执行一次。依据 JLS §17.4.5 `volatile` 全序（独立模型核验单次关闭 275 状态 / 两次并发关闭 1,863 状态均 0 违例），必精确收敛至 `finalizeCount == 1 && closeCount == 1 && resourcesClosed == true && wip == 0`。

### 4.3 全通道非阻塞分发、原子优先级与全场景自愈对账（解决 P0-01 / R2-P1-03 / R3-P1-02 / R4-P1-05 & M22/M23）
- **引擎 SLF4J 通道**：容量 `1024`，满丢弃计 `droppedEngineEvents`。
- **任务 `Log` 通道**：单一 `taskQueueLock` 保护容量 `256` 的 `ArrayDeque`；普通 `WARN` 仅在 `size < 224` 准入，高优先级（`INITIAL_SYNC_SUMMARY`、`SERVICE_STOP_SUMMARY`、`ERROR` 告警）可用全部 `256` 槽位（满时优先淘汰最旧非高优先级 `WARN`），彻底消除最后 33 槽位并发竞态（M22）；入队终态事件自带标量字段与目标 `Log` 引用。
- **外部/V2 Sink 单一 FIFO 邮箱 + 溢出/异常统一自愈对账（M23）**：每个附加 Sink 独占 1 个 FIFO 邮箱（容量 `1024`），每条 `REGISTER`/`CLOSE` 命令携带注册表单调 `registryVersion`：
  1. **两种触发统一进入对账态**：无论是（a）生命周期命令因邮箱满**溢出**，还是（b）正常出队执行 `sink.onMetricRegistered(...)` / `sink.onMetricGroupClosed(...)` **抛出非致命异常**（R4-P1-05），均计入对应计数器（`lifecycleDispatchOverflows` / `sinkFailures`），并在 `mailboxLock` 内**清空邮箱中全部陈旧生命周期命令**（防止旧 `REGISTER` 晚于对账被消费而复活已关闭 Scope）、递增 `reconcileEpoch`、置 `needsReconcile = true`；
  2. **独立退避重试唤醒**：当 `needsReconcile == true` 时，即使邮箱此后空闲无新事件到达，Sink 工作线程也不永久退出，而是在 `mailboxLock` 条件变量上按有界指数退避（默认 `100ms → 200ms → 500ms → 1s → max 5s`，测试可注入退避策略）自主唤醒重试：锁外从 `PaimonMetricsRegistry#snapshotActiveMetrics()` 读取带 `snapshotVersion` 的权威活跃快照并调用 `sink.onReconcile(snapshotVersion, live)`；成功且 `reconcileEpoch` 未变则清 `needsReconcile`、重置退避并推进 `lastReconciledVersion = snapshotVersion`（丢弃 `<= lastReconciledVersion` 旧命令）；抛错则计 `sinkFailures` 保持 `needsReconcile = true` 继续退避重试；
  3. **关闭立即唤醒与最终对账屏障（统一由 `performResourceCloseLocked()` 触发）**：在 `terminalFinalized == true`（或未启动回滚）之后，由单消费者关闭执行路径 `performResourceCloseLocked()` 统一注销残余 `TableMetricScope`、立即唤醒各 Sink 并在队列排空后对账最终空快照。最终对账最多尝试 3 次，成功或用尽预算后调用一次 `sink.close()`。对账与关闭的每次非致命异常均计入 `sinkFailures`。即使最终对账未成功，也释放引用并关闭线程池。
- **ClassLoader 友好线程边界（区分控制线程与分发线程，解决 R6-P1-01）**：
  - **专用控制线程（`metricsControlThread`）**：在专用根 `ThreadGroup` 下显式调用 `thread.setContextClassLoader(null)` 的单一 `daemon` 线程（**不采用** `keepAlive=60s` 空闲池退出，避免运行期空闲退出），仅在 `TERMINAL_FROZEN` 完成定稿并执行 `drainCloseAsSingleConsumer()` 后退出 `run()`；
  - **异步分发通道（SLF4J / TapLog / per-Sink 邮箱）**：使用专用根 `ThreadGroup` 下的 daemon 线程并显式清空 TCCL。每个通道有一个可空闲退出的 worker（`core=0, max=1, keepAlive=60s`）和一个预启动的 launcher。运行期 launcher 不超时，避免业务线程创建线程。终态汇总入队后，两个日志通道排空并关闭。外部 Sink 的 launcher 启用 60 秒空闲超时，即使 `FAILED_RETAINED` 长期未恢复也可退出。每个外部 Sink 在初始化时预建一个未启动的关闭线程。终态冻结后收到关闭请求时，若已有 worker 正在排空邮箱，由它完成最终对账和关闭，否则由关闭线程接管，无需重启 launcher。

### 4.4 项目目录结构（Project Structure）
目录布局延续 `io.tapdata.connector.paimon.metrics` 包（完整文件清单见 [`plan.md §4`](../../../tasks/write-metrics-monitoring/plan.md) 与 [`tasks.md`](../../../tasks/write-metrics-monitoring/tasks.md)），核心新增/改造边界为：`PaimonConfig`、`spec.json`、`PaimonMicroBatchCoordinator`（只读 `peekMetricsSnapshot`）、`PaimonStopController`（唯一 `onTerminal` 钩子）、`PaimonService`、`PaimonTableWriteContextFactory`、`PaimonTableWriteContext`、`AbstractPaimonBucketWriterStrategy` 及全部 5 个具体策略（统一 `emitToNativeWriter` `emittedRows` 计数）、`PaimonCompactionLifecycle`、`PaimonCompactionExecutor`。

---

## 5. 监控策略：场景、触发时机与指标矩阵（Monitoring Policy）

### 5.1 通道分工
- **引擎 `TapLogger` 主通道（`TAG=PaimonMetrics`，输出至引擎控制台 `PDK` logger）**：承载全部 11 类 `EventType`（含 `diagnostic_failure`）。
- **Tapdata 任务 `Log` 副通道**：**仅承载** `INITIAL_SYNC_SUMMARY`、`SERVICE_STOP_SUMMARY`、`DEGRADATION_ALERT` 三类事件；常规心跳、Commit、Compaction 及 `diagnostic_failure` 不进入任务 `Log`。正常后端下双通道送达；饱和时高优先级水位保护里程碑与 `ERROR` 告警，溢出记录 `droppedTaskLogs`。

### 5.2 五大场景触发与指标明细

#### 场景 A：常规写入心跳（`WRITE_HEARTBEAT` + `SERVICE_HEARTBEAT`）
- **周期**：截止点驱动调度，节点级配置 `metricsReportIntervalSeconds`（默认 `180s`，范围 `[10, 86400]`）。
- **多表控噪**：活跃表（`windowRecords > 0 || bufferedRecords > 0 || hasPendingCommit || waitingTasks > 0 || runningTasks > 0 || windowCompactionsCompleted > 0`）每表 1 条 `write_heartbeat` + 1 条 `service_heartbeat`（无活跃表则总览亦静默）；无合并活动表不含 compaction/level0 字段。
- **窗口 P95 口径**：`write_heartbeat` 的 `writeBatchP95Ms`/`writeBatchMaxMs` 来自随心跳原子重置的**单窗口有界蓄水池**（容量 256 样本，严格对齐本次心跳窗口），区别于 Commit 滚动 100 样本 `PaimonDualHistogram`。
- **Offset Callback 归属**：仅输出在 `service_heartbeat`（`offsetCallbacksSucceeded`, `offsetCallbacksFailed`, `offsetCallbackPublishFailed`, `offsetCallbackP95Ms`），不归入单表 `write_heartbeat`。

#### 场景 B：Commit 提交事件（`COMMIT_COMPLETED` / `COMMIT_SUMMARY`）
- **正交归因（解决 R2-P1-01 / R3-P1-04 / R4-P1-02 / R4-P1-03 & M01–M04）**：每个逻辑提交（含 `FINAL_COMMIT`）以 `(generationId, identifier, nativeCallSeq)` 追踪 `NativeCommitStatus`、`StateSaveStatus`、`LogicalCommitStatus`、`nativeCommitCalls`、`connectorRetryCount`、`kernelRetryProven`、`kernelRetryCount`（不可证实为 `-1L`）及经 `instanceof CommitMessageImpl` 安全提取的 `compactIndexFilesPresent`（读取 `((CommitMessageImpl) msg).compactIncrement().newIndexFiles()/deletedIndexFiles()`；遇未知 `CommitMessage` 实现仅监控降级为 `false`，绝不改动 `PaimonNativeWriteAccess#hasFinalCompaction` 及既有业务异常语义）。
  - **严格双重守卫**：全部确认型内核字段（`kernelRetryCount`, `kernelDurationMs`, `attempts`, `snapshots`, `filesAdded`, `filesDeleted`, `filesCommitCompacted` 等）必须同时满足 **`nativeConfirmed && kernelReportFresh`**（区分“证实零重试”与“无法确认”，无证据时一律**省略**而非输出 `0`！）。满足双重守卫时计算 `kernelRetryCount = Math.max(0L, attempts - generatedSnapshots)`、按 `(generationId, identifier)` 去重累加 `commit_files_added_total`/`deleted_total`，并在 `compactionPayloadProven == true`（覆盖数据文件、Changelog 及 Index-only Compact）时输出合并落地字段——即便随后 `stateSaveStatus == FAILED`（M04），原生确认与重试证据仍完整保留！
  - `FILTER_ALREADY_COMMITTED`（`filterAndCommit` 返回 `0` 且无新 reportSeq）不读过期 `latestCommit`、不累加文件数（M03）；原生失败不输出确认文件/重试字段且不虚报合并落地（M02）。
- **10s 高频节流**：仅满足**全部条件**（`DIRECT_CONFIRMED && stateSave == SUCCEEDED && kernelReportFresh && kernelSnapshot != null && connectorRetryCount == 0 && kernelRetryCount == 0 && durationMs < 10s && !compactionPayloadProven`）的已证实普通提交才参与 10s 聚合（杜绝将未知文件数按 `0` 计入 `commit_summary`！）；首条直出，`< 10s` 内后续同类提交聚合成桶，`>= 10s` 或遇到不符合条件的直出/心跳/DDL/终态时原子刷出 1 条 `commit_summary`（零重复统计）。

#### 场景 C：Compaction 小文件合并专项（平时静默）
- **能力感知**：由 `TableMetricCapabilities` 覆盖 6 类表形态 + `write-only=true`；无在线合并静默，Append 省略 Level0/TotalFileSize。
- **三类触发（适用全部写入阶段）**：
  1. **完成事件（`compaction_completed` / `compaction_summary`）**：首次或距上次直出 `>= 30s`、或 `durationMs >= 30s`（`compactionSlowBypassMs`）、或 `beforeBytes >= 256 MiB` 直出（`beforeBytes == 0` 省略 `compressionRatio`）；`< 30s` 连续小合并聚合为 `compaction_summary`。
  2. **长耗时在途心跳（`compaction_in_progress`）**：运行中单任务 `elapsedMs >= 30s` 起每 `30s` 输出 1 条在途心跳（含 `waitingTasks`, `runningTasks`, 回绕安全 `SlidingBusyWindow` `threadBusyPct` 及主键表 `maxLevel0Files`）。
  3. **Commit 合并落地联动**：见场景 B。

#### 场景 D：阶段里程碑汇总（双通道：SLF4J + 任务 `Log`）
1. **`initial_sync_summary`**：首批非空全量写入在处理第一条记录前开始计时，计入本批写入期间完成的 Compaction 次数和输入输出字节数。单表 `afterInitialSync()` 确认后基于 `InitialSyncStats` 输出（空表合法输出 `totalRecords=0, elapsedMs >= 0, avgTps=0.0`）。
2. **`service_stop_summary`**：`PaimonStopController` 发布不可变 `Terminal` 后由全无锁 `onTerminalFreezeRequested` 唤醒专用单消费者 `metricsControlThread` 排空已准入读者并基于 `ServiceLifetimeStats` 唯一定稿一次（含 `totalTablesOpened`、全部累计与全套诊断计数器，详见 `data-model.md §4.2`），本地保存快照并高优先级投递。

#### 场景 E：异常/退化告警（`DEGRADATION_ALERT`，10 类，双通道 + 原子 300s 冷却）与非提交诊断（`DIAGNOSTIC_FAILURE`）
- **原子冷却与即时单点结算（解决 R3-P1-06 & M27）**：连续越界状态（`AlertConditionState`）与冷却状态（`AlertCooldownState`）在同一叶锁内原子判定与更新。每次告警被冷却抑制时，**当场同步递增** `ServiceLifetimeStats.alertsSuppressedTotal` 与 `cooldown.suppressedCount`（后者仅用于下次发射输出 `suppressedSinceLast` 后归零）；因此无论后续正常再发射、4096 满表 LRU 淘汰（记 `alertStateEvictions++`）还是表关闭，总抑制数永远单点精确结算、零重复零丢失（M27）。
- **独立队列检查周期**：当 `waitingTasks > 0` 时，调度器每 `compactionQueueCheckIntervalMs`（`30s`）检查一次 `COMPACTION_QUEUE_BACKLOG`（连续 2 个检查周期 `waitingTasks >= 8` 且未下降）；`waitingTasks == 0` 时零调度。
- **10 类 `AlertCode` 精确规则**（逐告警必填与条件可选字段见 `data-model.md §4.3`）：
  1. `BUFFER_PREEMPT_SURGE` (`WARN`)：同代次有效采样（`>= 0`）增量累计单窗口 `>= 3`（`-1` 跳过且不覆写基线，M15）。
  2. `BUFFER_HIGH_WATERMARK` (`WARN`)：`bufferTotalBytes > 0` 且使用率 `>= 85%`，需 2 次 `sampleSequence` 递增、未过期且间隔 `>= gaugeRefreshMinIntervalMs` 的独立采样（M16），或单次有效采样伴随 `preemptDelta > 0`。
  3. `COMMIT_RETRY` (`WARN`)：`(kernelRetryProven && kernelRetryCount > 0) || connectorRetryCount > 0`（M01 零误报；`kernelRetryCount`/`attempts`/`snapshots` 仅 `nativeConfirmed && kernelReportFresh` 时输出）。
  4. `SLOW_COMMIT` (`WARN`)：`connectorDurationMs >= 10_000 ms`（`kernelDurationMs`/`attempts`/`filesAdded`/`deltaRecordsAppended` 仅 `nativeConfirmed && kernelReportFresh` 时输出）。
  5. `COMMIT_FAILED` (`ERROR`)：仅 `failureStage` ∈ `{PREPARE, COMMIT, CONFIRM, STATE_SAVE}`（首次不抑制，`STATE_SAVE` 时保留原生确认与文件/重试证据，M04）。重试失败时，`errorType` 取最后失败阶段的异常类型。STOP 使用业务抛出的首个异常对象去重。
  6. `LEVEL0_BACKLOG` (`WARN`)：仅 `level0Supported == true`，新鲜有效采样 `maxLevel0Files >= Math.max(20, capabilities.compactionTrigger)` 且连续 2 次时间间隔 `>= gaugeRefreshMinIntervalMs` 采样满足。
  7. `COMPACTION_QUEUE_BACKLOG` (`WARN`)：Connector `waitingTasks >= 8` 且连续 2 个独立 `30s` 检查周期未下降（下降即重置基线）。
  8. `SLOW_COMPACTION` (`WARN`)：单任务运行或完成耗时 `>= 60_000 ms`，按 `taskId` 去重（仅 `phase=completed` 附 `beforeFiles`/`beforeBytes`）。
  9. `COMPACTION_FAILED` (`ERROR`)：`CompactionOutcome` ∈ `{NATIVE_TASK_FAILURE, CONTROL_FAILURE}`（含取消后迟到独立 `IOException`/`Error`，M10）。
  10. `COMPACTION_DISCARDED_ON_STOP` (`WARN`)：`PaimonStopController.FinalAttempt` 新增只读方法 `hasInitialPrepareBudget()`（直接返回创建时门禁内固定的不可变 `allowance > 0`，彻底消除 `beginFinal()` 置 `ready=true` 后至首次采样窗口内取消被误判为预算不足，解决 `R3-P1-01` & `R4-P1-01`）。`PaimonTableWriteContext#closeForStop` 按严格顺序生成权威 `FinalCompactionDecision`：① `admitFinalCommit` 胜出 → `discarded=false`（即使随后超时也绝不归类为弃提交）；② `!attempt.hasInitialPrepareBudget()` → `BUDGET_EXHAUSTED`（M11）；③ `attempt.cancelRequested()` → `STOP_CANCELLED`（含首次采样前取消）；④ `controller.isRetained()` → `BUDGET_EXHAUSTED`；⑤ 原生最终合并普通失败 → `NATIVE_FAILURE`。按 `(tableKey, finalAttempt)` 仅发射一次。
- **非提交诊断（`EventType.DIAGNOSTIC_FAILURE`）**：`failureStage` ∈ `{WRITE, OFFSET_CALLBACK, DDL, STOP_CONTROL}` 走引擎 SLF4J `ERROR`（`event=diagnostic_failure`），不混入 `COMMIT_FAILED`。

---

## 6. 配置规范（Configuration Contract）

节点级配置（`spec.json` `configOptions.node.properties`，`x-index: 160 / 165`），三语 `en_US`/`zh_CN`/`zh_TW` 完整；在 `load()`、`validate()`、`PaimonMetricsConfig.from()` 一致校验：
- `enableMetrics`（默认 `true`，仅接受 `null` / `Boolean` / `"true"` / `"false"` 忽略大小写；允许表级同值、拒绝不同值或非法值）；
- `metricsReportIntervalSeconds`（默认 `180`，`[10, 86400]` `BigDecimal#intValueExact()`，即使 `enableMetrics=false` 亦校验；允许表级同值、拒绝不同值或非法值）。

当 `nodeConfig` 为 `null` 或空 Map 时，`onStart` 仍校验这两个表级监控键，保留原有业务配置的绑定条件。关闭监控时，工厂创建的桶策略跳过行计数，Offset Callback 和 Compaction 跳过监控计时，Compaction 跳过观察者调用。

---

## 7. 面向 Prometheus 的指标模型与二期适配契约（Prometheus Alignment）

- **白名单低基数标签（统一值域，解决 R2-P1-06 / R3-P1-07 / R4-P2-02 / R5-P2-02 / R6-P2-01 & M18）**：`warehouse`（最终生效存储身份的 12 位 SHA-256 摘要，在应用全部 `s3Properties`/存储选项后的实际 FileIO 路径上解析最终生效端点——S3A 依次优先解析 `fs.s3a.bucket.<bucket>.accesspoint.arn`（Hadoop 3.3.6 `S3AFileSystem:966–974` 优先于普通 endpoint）→ `fs.s3a.bucket.<bucket>.endpoint` → `fs.s3a.endpoint` → `s3Endpoint` 并规范 SSL 协议；Paimon S3 取最终 `s3.endpoint`；OSS 取 `fs.oss.endpoint`/`ossEndpoint`；HDFS 取权威 host:port；本地取 `local`——与规范 `getFullWarehousePath()` 组合且排除任何凭证密钥，防同配置路径因 Access Point / 全局 / bucket 级端点覆盖产生碰撞）、`table`、`bucket_mode`、`operation`（`insert|update|delete`）、`trigger`（8 值）、`result`（统一 3 值：`success|failed|publish_failed`，Commit 用 `success|failed`，Offset Callback 用 `success|failed|publish_failed`）、`alert_code`（10 值）、`severity`（`WARN|ERROR`）。严禁 `owner`、`serviceInstanceId`、`generationId`、`taskId`、`snapshotId`、`commitIdentifier`、`errorSummary`、`partition`。
- **隔离边界（V1 vs V2）**：V1 按 `PaimonService` 隔离 Registry；异库同名表通过 `warehouse` 导出标签完全隔离（M18）；**同库多 `PaimonService` 共享 V2 Engine 全局 Registry 时**，服务级序列（如 `offset_callbacks_total`）由 V2 `PrometheusMetricsSink` 构造注入的 Engine 级低基数稳定 `task_scope` 常量标签（或按任务独立 `CollectorRegistry`）隔离所有权，不在 V1 使用随机 UUID 作为标签。
- **序列预算（`maxTrackedTables = 1024`）**：超出预算的新表仍正常输出 SLF4J 事件，但跳过每表 Prometheus 序列注册并累加 `tableSeriesBudgetOverflows`（发一次冷却诊断），防止海量分表击穿时序库。
- **原子只读原语（解决 R2-P1-05 & M24）**：`ReadOnlyHistogram#snapshot()` 单次锁内返回不可变 `HistogramSnapshot(count, sumSeconds, upperBoundsSeconds, cumulativeBucketCounts, windowP95Millis, windowMaxMillis)`，并发抓取恒满足 `+Inf == count` 与桶单调。
- **规范指标清单**：完整 28 项（含 `paimon_connector_write_emitted_rows_total`、服务级 `paimon_connector_offset_callbacks_total{warehouse, result}` 与 `paimon_connector_offset_callback_duration_seconds{warehouse}`、`paimon_connector_compaction_max_total_file_bytes`，表级指标均携带 `warehouse` 标签）详见 [`contracts/metrics-spi.md`](../../../tasks/write-metrics-monitoring/contracts/metrics-spi.md) Contract 2.3。

---

## 8. 日志格式规范与强制反例验收（Log Format & M01–M27）

- **SLF4J 日志格式**：固定前缀 `[paimon-metrics] `，统一头顺序 `event=<name> owner=<owner8> [table=<tableKey>] ...`，严格标量 `key=value`，白名单脱敏 `errorSummary`。
- **27 项强制反例（M01–M27）**：完整覆盖 R1 的 `M01–M18` 与 R2 新增的 `M19–M27`（含 `M19` Terminal 发布后迟到提交冻结、`M20` 并发 retain/close/recovery 单次定稿、`M21` 原生 `CompactTimer` 异常叠加 SLF4J 阻塞、`M22` 多生产者争抢任务日志最后 33 槽位、`M23` 生命周期溢出对账归零、`M24` 并发抓取 `+Inf == count`、`M25` `KEY_DYNAMIC` 跨分区合成 DELETE & `RowKindFilter` 口径、`M26` 多表依赖 Callback 延迟返回与发布失败、`M27` 4096 key LRU 淘汰不丢抑制次数），统一追踪表见 [`plan.md §6`](../../../tasks/write-metrics-monitoring/plan.md)。

---

## 9. 边界约束与延后项（Boundaries & Deferred to V2）

- **Always**：严格 Java 8 `<release>8</release>` 编译、单向锁序 Level 0→4、三层异常隔离、标量白名单脱敏、防假绿 Surefire XML 与唯一 Shade Jar 校验。
- **Ask First**：新增第三方 Maven 依赖；在 `spec.json` 增加超出 2 项的 UI 配置；修改 STOP/Spill 核心语义。
- **Never**：禁止业务/STOP/调度线程同步调用外部 Sink 或日志后端；禁止在 `PaimonStopController.gate` 内调用外部组件或取其他锁；禁止将常规心跳/普通提交/普通合并/`diagnostic_failure` 写入任务 `Log`；禁止暴露可变 Paimon `Metric` 给外部 Sink；禁止跨线程轮询原生 `CompactTimer` 或遍历内核 `HashMap`。
- **Deferred to V2**：`PrometheusMetricsSink`（对接 Engine 全局 Registry / HTTP `/metrics` 及跨任务静态标签治理）、Pushgateway 生命周期协议、读链路 `ScanMetrics` 策略、`ExpireSnapshots` 内核改造与外部 Grafana/Alertmanager 交付。

---

## 附录 A　Milestone 2 本地验收记录（2026-12-21）

基于 `develop` `5e4fea9f2a8c4324b19b8f2ca579bbd722639d11` 和本工作区的 Milestone 1。按 [quickstart.md](../../../tasks/write-metrics-monitoring/quickstart.md) 使用 JDK 17.0.20、Maven 3.9.16 离线构建及 Byte Buddy Agent 1.12.23。生产和测试字节码主版本分别为 52（Java 8）和 55（Java 11）。校验脚本均使用 `python3 -B -O`。

### A.1　Checkpoint C、D、E

每轮通过独立 `reportNameSuffix` 核对每个预期测试类的当次 Surefire XML。各轮包含重复用例，表内数字分别统计。

| 验收范围 | 套件 | 用例 | 失败 | 错误 | 跳过 | 当次报告后缀 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| C · Commit、Compaction、Executor、FinalCompaction | 4 | 45 | 0 | 0 | 0 | `run-12d80cb10e93` |
| D · Scenario 3 | 6 | 68 | 0 | 0 | 0 | `run-cf440b031072` |
| D · STOP、保留恢复、构造恢复 | 3 | 20 | 0 | 0 | 0 | `run-6df3f84519be` |
| E · Scenario 4，M01–M27 及既有回归 | 22 | 191 | 0 | 0 | 0 | `run-2c15a499062a` |

- R8-P2-01 保留同桶 A/B 竞争和 A/C/B 交错测试。任务已出队、尚未进入 Callable 时取消，仅释放等待计数。只有先前为 `RUNNING` 的终结路径释放运行计数和句柄。
- R8-P2-02 先发布截止点再唤醒控制线程，最后一次检查与 `parkNanos` 之间无阻塞调用。实时时钟下，5 次本地提交和 5 个执行器合并任务均首条直出，随后不再提交事件，分别在 10 秒和 30 秒到期后汇总其余 4 条。

### A.2　全量打包与基线复核

| 范围 | 套件 | 用例 | 失败 | 错误 | 跳过 | Maven 结果 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| §3.1 原命令，Paimon 模块 | 116 | 1491 | 0 | 5 | 1 | BUILD FAILURE |
| §3.1 原命令，含依赖模块 | 130 | 1582 | 0 | 5 | 1 | BUILD FAILURE |
| 补充打包，Paimon 模块 | 115 | 1486 | 0 | 0 | 1 | BUILD SUCCESS |
| 补充打包，含依赖模块 | 126 | 1556 | 0 | 0 | 1 | BUILD SUCCESS |

首轮发现清理测试仍模拟旧 Factory 重载。改为匹配实际调用的含监控参数重载后，`PaimonServiceIncompleteCleanupTest` 的异常身份、资源占用与后续写入和 DDL 隔离断言在独立验证和全量复跑中均通过。

**§3.1 全量门禁仍未通过。** 复跑的 5 个错误来自 `PaimonS3ConditionalWriteContractTest`（3 例）及 `PaimonHadoopFileIoOwnershipTest`（2 例）。在干净的 detached `develop` 上重跑这两个套件和清理测试，10 例中相同 5 例在 `Net.bind0` 报 `Operation not permitted`。独立绑定 `127.0.0.1:0` 也被沙盒拒绝。另有 1 项 `PaimonRustFsIntegrationTest` 因未启用 `PAIMON_RUSTFS_TEST=true` 按原条件跳过。

补充构建用 `-Dtest` 排除 Paimon 的 5 个端口绑定用例。逐项核对两轮 XML，模块其余 1486 项名称、数量和跳过状态一致。依赖模块 `sql-core` 有 3 个嵌套套件共 21 例未被类名筛选器选中，已用默认选择器单独复跑上游全部 14 套件 91 例，均通过。下列产物来自补充构建，完整验收仍需在允许本机端口绑定的环境执行 §3.1。

- §3.2 以显式失败分支验证唯一 Shade Jar `paimon-plus-connector-v1.0-SNAPSHOT-202612211658.jar`，含 73 个连接器监控类。禁用的指标 SDK 和 `org/slf4j/` 均为 0 项。Jar SHA-256 为 `261bf4e04a681ba823539931897f2a491474c392bf5f29a5c19760cf57217dae`。
- §3.3 独立干净 detached `develop` 与当前工作区的 compile 依赖集合各 202 个坐标（含模块根），双向差集均为空，排序集合 SHA-256 前 12 位同为 `cec9427cfcdc`。全仓 `*pom.xml` 相对基线无差异，工作区、暂存区和未跟踪检查均为空。

### A.3　同负载写入开销

本地 HASH_FIXED 主键表，8 桶、8 个 writer，每批 8 行。每种设置先预热 2 轮，再交替先后顺序各测 10 轮，每轮 700 批。以 `System.nanoTime()` 测量 `INITIAL_SYNC` 阶段的 `writeRecords`，取各轮每批耗时中位数，吞吐按中位数换算。未计入最终提交和关闭。采样时钟按每批 1 ms 推进，5 秒最小刷新间隔下，开启监控的每次运行含预热 8400 批仅采样 2 次。

| 运行 | 关闭 ns/批 | 开启 ns/批 | 耗时变化 | 关闭 行/秒 | 开启 行/秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 开发期独立运行 | 18406.52 | 18957.23 | +2.99% | 434629 | 422003 |
| 最终 Scenario 4 | 13349.52 | 15032.05 | +12.60% | 599272 | 532196 |
| §3.1 全量复跑 | 15327.38 | 15739.46 | +2.69% | 521942 | 508277 |
| 补充打包 | 14544.23 | 15304.23 | +5.23% | 550046 | 522731 |

各行均为同一进程内的开关对照。轮次间存在波动，仅反映本机写入路径，不能推算远端存储端到端开销。

### A.4　独立代码审查修复与无筛选全量终验（T029 关闭）

经独立只读 Codex 代码审查（R1 → R2 → R3）修复全部发现（含 R1 3 项 P1 + 11 项 P2 与 R2 Dispatcher 每通道独立 `launcher` + 基于 `entered` 确认与孤儿回收的可靠重试），**R3 正式裁决 `Approve`（0 P0 / 0 P1 / 0 遗留阻断，G1–G6 全部通过）**。

在允许本地端口绑定的宿主机环境中执行 `quickstart.md §3` 无筛选原命令全量验证（`recheck-3.sh`，离线 Maven 3.9.16、JDK 17.0.20、Byte Buddy Agent 1.12.23、`python3 -B -O`）：
- **Scenario 4（22 套件）**：**215 / 215 通过**（0 失败 / 0 错误 / 0 跳过，含新增 6 个 Dispatcher 竞争/隔离回归用例及 18 个 R1/R2 回归用例）；
- **§3.1 无筛选全量 `clean package`（`paimon-plus-connector` 116 套件）**：**1,515 个用例，0 Failures，0 Errors，1 Skipped**（`PaimonRustFsIntegrationTest` 因未设 `PAIMON_RUSTFS_TEST=true` 按原条件跳过；此前在 Codex 沙盒受阻的 5 个 S3/Hadoop 本地端口绑定测试全部通过）；
- **§3.2 唯一 Shade Jar**：`connectors/paimon-plus-connector/target/paimon-plus-connector-v1.0-SNAPSHOT-202612211750.jar`（75 个监控 class、0 禁用 SDK、0 `org/slf4j/`）；
- **§3.3 编译依赖双向比对**：相对干净 detached `develop`（`5e4fea9f2a`）共 202 个坐标，双向差集为空（SHA-256 前 12 位 `cec9427cfcdc == cec9427cfcdc`），全仓 `*pom.xml` 零变更。
